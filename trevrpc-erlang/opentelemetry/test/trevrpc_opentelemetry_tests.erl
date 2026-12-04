%% The interceptor's spans, the metrics and propagation, each on its own
%% and through a server and client on loopback, read back from the SDKs'
%% exporters.
%%
%% gleam export hex-tarball builds this module without the SDKs, which
%% are dev dependencies, so it does not include their headers: it reads
%% their records' fields from the headers when the tests run, and the
%% records the exporters send become maps of their fields (see records/1).
-module(trevrpc_opentelemetry_tests).

-include_lib("eunit/include/eunit.hrl").

-export([setup/0]).
%% The logger handler that sends the test the metadata of handler crashes,
%% and the telemetry handler that tells it of each call's stop event.
-export([log/2, stopped/4]).

%% The name the test exporters send spans and metrics to, which each test
%% that reads them registers.
-define(EXPORTS, trevrpc_opentelemetry_exports).
-define(TRACE_ID, <<"0af7651916cd43dd8448eb211c80319c">>).
-define(SPAN_ID, <<"b7ad6b7169203331">>).
-define(TRACEPARENT, <<"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01">>).

-define(ECHO, <<"/test.Otel/Echo">>).
-define(FAIL, <<"/test.Otel/Fail">>).
-define(CRASH, <<"/test.Otel/Crash">>).

%%% The SDKs

%% Starts the SDKs, once for every test in the node, with exporters that
%% send what they export to ?EXPORTS, and propagators for trace context and
%% baggage. gleam test starts every application first, the SDKs with their
%% defaults, so they are stopped and started again.
setup() ->
    case persistent_term:get(?MODULE, false) of
        true ->
            nil;
        false ->
            _ = application:stop(opentelemetry_experimental),
            _ = application:stop(opentelemetry),
            ok = load(opentelemetry),
            ok = load(opentelemetry_experimental),
            ok = application:set_env(opentelemetry, span_processor, simple),
            ok = application:set_env(opentelemetry, traces_exporter, {otel_exporter_pid, ?EXPORTS}),
            ok = application:set_env(opentelemetry, text_map_propagators, [trace_context, baggage]),
            ok = application:set_env(opentelemetry_experimental, readers, [
                #{
                    id => trevrpc_opentelemetry_reader,
                    module => otel_metric_reader,
                    config => #{exporter => {otel_metric_exporter_pid, {metric, ?EXPORTS}}}
                }
            ]),
            {ok, _} = application:ensure_all_started([
                opentelemetry, opentelemetry_experimental, telemetry, quic
            ]),
            persistent_term:put(?MODULE, true),
            nil
    end.

load(Application) ->
    case application:load(Application) of
        ok -> ok;
        {error, {already_loaded, _}} -> ok
    end.

%% Runs Test with ?EXPORTS registered to the test's process.
exporting(Test) ->
    setup(),
    true = register(?EXPORTS, self()),
    try
        Test()
    after
        unregister(?EXPORTS),
        flush()
    end.

flush() ->
    receive
        {span, _} -> flush();
        {metric, _} -> flush()
    after 0 -> ok
    end.

%% The fields of the SDKs' records that the tests read, which
%% record_fields/0 checks the headers have, so that a field the SDKs
%% rename fails there, not as a badkey in a test.
-define(READ_FIELDS, #{
    span => [
        name,
        kind,
        trace_id,
        span_id,
        parent_span_id,
        attributes,
        events,
        links,
        status,
        instrumentation_scope
    ],
    event => [name, attributes],
    link => [trace_id, span_id],
    metric => [name, scope, data],
    histogram => [datapoints],
    histogram_datapoint => [attributes, count, sum, explicit_bounds]
}).

%% The records of the SDKs' headers: a map from each record's name to its
%% field names, read once for every test in the node.
record_fields() ->
    case persistent_term:get({?MODULE, record_fields}, undefined) of
        undefined ->
            Fields = maps:merge(
                header_records(opentelemetry, "otel_span.hrl"),
                header_records(opentelemetry_experimental, "otel_metrics.hrl")
            ),
            Missing = [
                {Record, Field}
             || Record := Read <- ?READ_FIELDS,
                Field <- Read,
                not lists:member(Field, maps:get(Record, Fields, []))
            ],
            Missing =:= [] orelse error({missing_record_fields, Missing}),
            persistent_term:put({?MODULE, record_fields}, Fields),
            Fields;
        Fields ->
            Fields
    end.

%% The records of a header, which fails if epp cannot parse all of it, as
%% when a header it includes is missing, rather than leave records out.
header_records(Application, Header) ->
    Path = filename:join([code:lib_dir(Application), "include", Header]),
    {ok, Forms} = epp:parse_file(Path, []),
    case [Error || {error, Error} <- Forms] of
        [] -> ok;
        Errors -> error({header_errors, Path, Errors})
    end,
    maps:from_list([
        {Name, [field_name(Field) || Field <- Fields]}
     || {attribute, _, record, {Name, Fields}} <- Forms
    ]).

field_name({typed_record_field, Field, _Type}) -> field_name(Field);
field_name({record_field, _, {atom, _, Name}}) -> Name;
field_name({record_field, _, {atom, _, Name}, _Default}) -> Name.

%% Term with each of the SDKs' records in it, however deep, a map of its
%% fields, with the record's name under record, which no record of theirs
%% has a field of.
records(Term) when is_list(Term) ->
    [records(Element) || Element <- Term];
records(Term) when tuple_size(Term) > 0, is_atom(element(1, Term)) ->
    [Name | Values] = tuple_to_list(Term),
    case record_fields() of
        #{Name := Fields} when length(Fields) =:= length(Values) ->
            false = lists:member(record, Fields),
            maps:from_list([{record, Name} | lists:zip(Fields, records(Values))]);
        #{} ->
            Term
    end;
records(Term) ->
    Term.

%% The position of a record's field in its tuple, after the record's name.
field_index(Record, Field) ->
    #{Record := Fields} = record_fields(),
    {Field, Index} = lists:keyfind(Field, 1, lists:zip(Fields, lists:seq(2, length(Fields) + 1))),
    Index.

%% The next span the exporter sends whose name is Name, leaving the others
%% for later.
span(Name) ->
    Index = field_index(span, name),
    receive
        {span, Span} when element(1, Span) =:= span, element(Index, Span) =:= Name ->
            records(Span)
    after 5000 -> error({no_span, Name})
    end.

%% The package's version, which its tracer and meter have.
version() ->
    {ok, Version} = application:get_key(trevrpc_opentelemetry, vsn),
    list_to_binary(Version).

attributes(#{record := span, attributes := Attributes}) ->
    otel_attributes:map(Attributes).

%% The metrics of a collection now.
metrics() ->
    ok = otel_meter_server:force_flush(),
    collect([]).

collect(Acc) ->
    receive
        {metric, Metric} when element(1, Metric) =:= metric -> collect([records(Metric) | Acc])
    after 0 -> Acc
    end.

%% The histogram points of this package's metrics, by metric name, from a
%% collection now.
histograms() ->
    lists:foldl(
        fun
            (
                #{
                    record := metric,
                    name := Name,
                    scope := {instrumentation_scope, <<"trevrpc_opentelemetry">>, _, _},
                    data := #{record := histogram, datapoints := Points}
                },
                Acc
            ) ->
                Acc#{Name => Points ++ maps:get(Name, Acc, [])};
            (_, Acc) ->
                Acc
        end,
        #{},
        metrics()
    ).

%% The point of Name whose rpc.method is Method and whose status code is
%% Code.
point(Histograms, Name, Method, Code) ->
    Matching = [
        Point
     || #{attributes := #{'rpc.method' := M, 'rpc.response.status_code' := C}} =
            Point <- maps:get(Name, Histograms, []),
        M =:= Method,
        C =:= Code
    ],
    case Matching of
        [Point] -> Point;
        _ -> error({points, Name, Method, Code, Matching})
    end.

%%% Calls

%% What the interceptor sees of a call to Method over QUIC from Peer with
%% Metadata.
info(Method, Peer, Metadata) ->
    info(Method, Peer, Metadata, quic).

%% The same over Transport.
info(Method, Peer, Metadata, Transport) ->
    {Service, Name} = trevrpc_wire:method_names(Method),
    #{
        method => Method,
        service => Service,
        method_name => Name,
        kind => unary,
        metadata => Metadata,
        peer => Peer,
        transport => Transport,
        deadline => infinity,
        context => #{}
    }.

finished(Method, Status) ->
    {Service, Name} = trevrpc_wire:method_names(Method),
    #{
        method => Method,
        service => Service,
        method_name => Name,
        kind => unary,
        status => Status,
        elapsed => 1000
    }.

%% Runs Fun in a process of its own, as a call's interceptors and handler
%% run, and returns what it returns.
in_process(Fun) ->
    Self = self(),
    Ref = make_ref(),
    {Pid, Monitor} = spawn_monitor(fun() -> Self ! {Ref, Fun()} end),
    receive
        {Ref, Result} ->
            erlang:demonitor(Monitor, [flush]),
            Result;
        {'DOWN', Monitor, process, Pid, Reason} ->
            error(Reason)
    end.

%% Intercepts a call with Interceptor in a process of its own, and returns
%% the current span and baggage the handler would see, and the finish
%% function.
intercept(Interceptor, Info) ->
    in_process(fun() ->
        {ok, Finish} = Interceptor(Info),
        {otel_tracer:current_span_ctx(), otel_baggage:get_all(), Finish}
    end).

%%% Traces

interceptor_starts_a_server_span_ended_with_the_status_test() ->
    exporting(fun() ->
        Interceptor = trevrpc_opentelemetry:interceptor(),
        {Current, _, Finish} = intercept(
            Interceptor, info(?FAIL, {{192, 0, 2, 1}, 4433}, #{})
        ),
        ?assert(otel_span:is_recording(Current)),
        Finish(finished(?FAIL, trevrpc_status:new(internal, <<"database is down">>))),

        Span = span(<<"test.Otel/Fail">>),
        ?assertEqual(server, maps:get(kind, Span)),
        ?assertEqual(otel_span:span_id(Current), maps:get(span_id, Span)),
        ?assertEqual(undefined, maps:get(parent_span_id, Span)),
        ?assertEqual(
            #{
                'rpc.system.name' => <<"trevrpc">>,
                'rpc.method' => <<"test.Otel/Fail">>,
                'client.address' => <<"192.0.2.1">>,
                'client.port' => 4433,
                'network.transport' => <<"quic">>,
                'trevrpc.transport' => <<"quic">>,
                'rpc.response.status_code' => <<"INTERNAL">>,
                'error.type' => <<"INTERNAL">>
            },
            attributes(Span)
        ),
        ?assertEqual(opentelemetry:status(error, <<"INTERNAL">>), maps:get(status, Span)),
        %% The message the client was not told.
        [Event] = records(otel_events:list(maps:get(events, Span))),
        ?assertEqual(exception, maps:get(name, Event)),
        ?assertEqual(
            #{
                'exception.type' => <<"trevrpc.Status">>,
                'exception.message' => <<"database is down">>
            },
            otel_attributes:map(maps:get(attributes, Event))
        ),
        ?assertEqual(
            opentelemetry:instrumentation_scope(
                <<"trevrpc_opentelemetry">>,
                version(),
                <<"https://opentelemetry.io/schemas/1.43.0">>
            ),
            maps:get(instrumentation_scope, Span)
        )
    end).

%% Every transport's spans say which it was, and what network transport
%% that is.
spans_have_the_transport_test() ->
    exporting(fun() ->
        lists:foreach(
            fun({Transport, Name, Network}) ->
                Method = <<"/test.Otel/", Name/binary>>,
                {_, _, Finish} = intercept(
                    trevrpc_opentelemetry:interceptor(), info(Method, undefined, #{}, Transport)
                ),
                Finish(finished(Method, trevrpc_status:new(ok, <<>>))),
                ?assertMatch(
                    #{'network.transport' := Network, 'trevrpc.transport' := Name},
                    attributes(span(<<"test.Otel/", Name/binary>>))
                )
            end,
            transports()
        )
    end).

%% Every transport of trevrpc:transport() with its name and its
%% network.transport.
transports() ->
    [
        {quic, <<"quic">>, <<"quic">>},
        {http3, <<"http3">>, <<"quic">>},
        {webtransport, <<"webtransport">>, <<"quic">>},
        {qmux, <<"qmux">>, <<"tcp">>},
        {http2, <<"http2">>, <<"tcp">>},
        {websocket, <<"websocket">>, <<"tcp">>}
    ].

network_transport_test() ->
    [
        ?assertEqual(Network, trevrpc_opentelemetry:network_transport(Transport))
     || {Transport, _, Network} <- transports()
    ],
    ?assertError(function_clause, trevrpc_opentelemetry:network_transport(carrier_pigeon)).

%% A code that means the client or the call failed leaves the span's status
%% unset, and an unknown address leaves out the client's.
client_errors_are_not_server_errors_test() ->
    exporting(fun() ->
        {_, _, Finish} = intercept(
            trevrpc_opentelemetry:interceptor(), info(?ECHO, undefined, #{})
        ),
        Finish(finished(?ECHO, trevrpc_status:new(not_found, <<"no such user">>))),
        Span = span(<<"test.Otel/Echo">>),
        ?assertEqual(
            #{
                'rpc.system.name' => <<"trevrpc">>,
                'rpc.method' => <<"test.Otel/Echo">>,
                'network.transport' => <<"quic">>,
                'trevrpc.transport' => <<"quic">>,
                'rpc.response.status_code' => <<"NOT_FOUND">>
            },
            attributes(Span)
        ),
        ?assertEqual(undefined, maps:get(status, Span)),
        ?assertEqual([], otel_events:list(maps:get(events, Span)))
    end).

%% Without trust_remote, the span starts a new trace that links to the
%% client's span, and the client's baggage is dropped.
untrusted_remote_is_linked_test() ->
    exporting(fun() ->
        Metadata = #{<<"traceparent">> => ?TRACEPARENT, <<"baggage">> => <<"user=alice">>},
        {Current, Baggage, Finish} = intercept(
            trevrpc_opentelemetry:interceptor(), info(?ECHO, undefined, Metadata)
        ),
        Finish(finished(?ECHO, trevrpc_status:ok())),
        Span = span(<<"test.Otel/Echo">>),
        ?assertNotEqual(binary_to_integer(?TRACE_ID, 16), maps:get(trace_id, Span)),
        ?assertEqual(otel_span:trace_id(Current), maps:get(trace_id, Span)),
        ?assertEqual(undefined, maps:get(parent_span_id, Span)),
        [Link] = records(otel_links:list(maps:get(links, Span))),
        ?assertEqual(binary_to_integer(?TRACE_ID, 16), maps:get(trace_id, Link)),
        ?assertEqual(binary_to_integer(?SPAN_ID, 16), maps:get(span_id, Link)),
        ?assertEqual(#{}, Baggage)
    end).

%% With trust_remote, the span continues the client's trace, and the
%% handler gets the client's baggage.
trusted_remote_is_the_parent_test() ->
    exporting(fun() ->
        Metadata = #{<<"traceparent">> => ?TRACEPARENT, <<"baggage">> => <<"user=alice">>},
        {_, Baggage, Finish} = intercept(
            trevrpc_opentelemetry:interceptor(#{trust_remote => true}),
            info(?ECHO, undefined, Metadata)
        ),
        Finish(finished(?ECHO, trevrpc_status:ok())),
        Span = span(<<"test.Otel/Echo">>),
        ?assertEqual(binary_to_integer(?TRACE_ID, 16), maps:get(trace_id, Span)),
        ?assertEqual(binary_to_integer(?SPAN_ID, 16), maps:get(parent_span_id, Span)),
        ?assertEqual([], otel_links:list(maps:get(links, Span))),
        ?assertMatch(#{<<"user">> := {<<"alice">>, _}}, Baggage)
    end).

%% An untrusted span keeps the span an earlier interceptor started as its
%% parent.
untrusted_keeps_an_earlier_span_test() ->
    exporting(fun() ->
        Metadata = #{<<"traceparent">> => ?TRACEPARENT},
        {Outer, Inner} = in_process(fun() ->
            Tracer = opentelemetry:get_tracer(test),
            Earlier = otel_tracer:start_span(Tracer, <<"earlier">>, #{}),
            _ = otel_tracer:set_current_span(Earlier),
            {ok, Finish} = (trevrpc_opentelemetry:interceptor())(info(?ECHO, undefined, Metadata)),
            Current = otel_tracer:current_span_ctx(),
            Finish(finished(?ECHO, trevrpc_status:ok())),
            _ = otel_span:end_span(Earlier),
            {Earlier, Current}
        end),
        Span = span(<<"test.Otel/Echo">>),
        ?assertEqual(otel_span:span_id(Inner), maps:get(span_id, Span)),
        ?assertEqual(otel_span:trace_id(Outer), maps:get(trace_id, Span)),
        ?assertEqual(otel_span:span_id(Outer), maps:get(parent_span_id, Span)),
        ?assertEqual(1, length(otel_links:list(maps:get(links, Span))))
    end).

%% A propagator of the options' replaces the global one.
interceptor_propagator_option_test() ->
    exporting(fun() ->
        Metadata = #{<<"traceparent">> => ?TRACEPARENT, <<"baggage">> => <<"user=alice">>},
        Interceptor = trevrpc_opentelemetry:interceptor(#{
            trust_remote => true,
            propagator => otel_propagator_text_map_composite:create([baggage])
        }),
        {_, Baggage, Finish} = intercept(Interceptor, info(?ECHO, undefined, Metadata)),
        Finish(finished(?ECHO, trevrpc_status:ok())),
        Span = span(<<"test.Otel/Echo">>),
        %% The trace context propagator is not there to read traceparent.
        ?assertNotEqual(binary_to_integer(?TRACE_ID, 16), maps:get(trace_id, Span)),
        ?assertMatch(#{<<"user">> := {<<"alice">>, _}}, Baggage)
    end).

%% A tracer of the options' replaces this package's.
tracer_option_test() ->
    exporting(fun() ->
        Tracer = opentelemetry:get_tracer(trevrpc_opentelemetry_other),
        {_, _, Finish} = intercept(
            trevrpc_opentelemetry:interceptor(#{tracer => Tracer}), info(?ECHO, undefined, #{})
        ),
        Finish(finished(?ECHO, trevrpc_status:ok())),
        Span = span(<<"test.Otel/Echo">>),
        ?assertMatch(
            {instrumentation_scope, <<"trevrpc_opentelemetry_other">>, _, _},
            maps:get(instrumentation_scope, Span)
        )
    end).

options_test_() ->
    [
        ?_assertError(
            {invalid_option, trust_remote},
            trevrpc_opentelemetry:interceptor(#{trust_remote => yes})
        ),
        ?_assertError(
            {invalid_option, tracer},
            trevrpc_opentelemetry:interceptor(#{tracer => global})
        ),
        ?_assertError(
            {invalid_option, meter},
            trevrpc_opentelemetry:attach_metrics(#{meter => 1})
        )
    ].

%%% Status codes

status_codes_test() ->
    ?assertEqual(<<"OK">>, trevrpc_opentelemetry:status_code(ok)),
    ?assertEqual(<<"DEADLINE_EXCEEDED">>, trevrpc_opentelemetry:status_code(deadline_exceeded)),
    ServerErrors = [
        Code
     || Code <- trevrpc_status:codes(), trevrpc_opentelemetry:server_error(Code)
    ],
    ?assertEqual(
        [unknown, deadline_exceeded, unimplemented, internal, unavailable, data_loss],
        ServerErrors
    ).

%%% Propagation

propagate_test() ->
    setup(),
    Tracer = opentelemetry:get_tracer(test),
    otel_tracer:with_span(Tracer, <<"client">>, #{}, fun(SpanCtx) ->
        otel_baggage:set(<<"user">>, <<"alice">>),
        #{timeout := 5000, metadata := Metadata} = trevrpc_opentelemetry:propagate(#{
            timeout => 5000, metadata => #{<<"x-kept">> => <<"yes">>}
        }),
        #{<<"traceparent">> := Traceparent, <<"baggage">> := <<"user=alice">>} = Metadata,
        ?assertEqual(<<"yes">>, maps:get(<<"x-kept">>, Metadata)),
        TraceId = iolist_to_binary(otel_span:hex_trace_id(SpanCtx)),
        SpanId = iolist_to_binary(otel_span:hex_span_id(SpanCtx)),
        ?assertMatch(<<"00-", TraceId:32/binary, "-", SpanId:16/binary, "-01">>, Traceparent),
        ok = trevrpc_metadata:validate(Metadata),

        %% Only what the options' propagator injects.
        #{metadata := OnlyBaggage} = trevrpc_opentelemetry:propagate(#{}, #{
            propagator => otel_propagator_text_map_composite:create([baggage])
        }),
        ?assertEqual(#{<<"baggage">> => <<"user=alice">>}, OnlyBaggage)
    end).

%% Without a span or baggage, there is nothing to send.
propagate_nothing_test() ->
    setup(),
    in_process(fun() ->
        ?assertEqual(#{metadata => #{}}, trevrpc_opentelemetry:propagate(#{}))
    end).

%%% Metrics

stop(Meta, Measurements) ->
    telemetry:execute(
        [trevrpc, server, call, stop],
        maps:merge(
            #{duration => 0, monotonic_time => 0, request_body_len => 0, response_body_len => 0},
            Measurements
        ),
        Meta
    ).

meta(Method, Registered, Code) ->
    meta(Method, Registered, Code, quic).

meta(Method, Registered, Code, Transport) ->
    {Service, Name} = trevrpc_wire:method_names(Method),
    #{
        method => Method,
        service => Service,
        method_name => Name,
        kind => unary,
        registered => Registered,
        peer => undefined,
        transport => Transport,
        telemetry_span_context => make_ref(),
        status => trevrpc_status:new(Code, <<>>)
    }.

metrics_record_each_call_by_method_and_status_test() ->
    exporting(fun() ->
        ok = trevrpc_opentelemetry:attach_metrics(),
        try
            ?assertEqual({error, already_exists}, trevrpc_opentelemetry:attach_metrics()),
            Second = erlang:convert_time_unit(1, second, native),
            Method = <<"/test.Metrics/Record">>,
            stop(meta(Method, true, ok), #{
                duration => 2 * Second, request_body_len => 3, response_body_len => 5
            }),
            stop(meta(Method, true, internal), #{duration => Second}),
            %% Methods the server does not register share one attribute
            %% value.
            stop(meta(<<"/a.B/c">>, false, permission_denied), #{}),
            stop(meta(<<"/d.E/f">>, false, permission_denied), #{}),

            Histograms = histograms(),
            Ok = point(Histograms, 'rpc.server.call.duration', <<"test.Metrics/Record">>, <<"OK">>),
            ?assertEqual(1, maps:get(count, Ok)),
            ?assertEqual(2.0, maps:get(sum, Ok)),
            ?assertEqual(
                #{
                    'rpc.system.name' => <<"trevrpc">>,
                    'rpc.method' => <<"test.Metrics/Record">>,
                    'network.transport' => <<"quic">>,
                    'trevrpc.transport' => <<"quic">>,
                    'rpc.response.status_code' => <<"OK">>
                },
                maps:get(attributes, Ok)
            ),
            ?assertEqual(
                [0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10],
                maps:get(explicit_bounds, Ok)
            ),
            Internal = point(
                Histograms, 'rpc.server.call.duration', <<"test.Metrics/Record">>, <<"INTERNAL">>
            ),
            ?assertMatch(
                #{'error.type' := <<"INTERNAL">>}, maps:get(attributes, Internal)
            ),
            Other = point(
                Histograms, 'rpc.server.call.duration', <<"_OTHER">>, <<"PERMISSION_DENIED">>
            ),
            ?assertEqual(2, maps:get(count, Other)),
            Request = point(
                Histograms, 'rpc.server.request.size', <<"test.Metrics/Record">>, <<"OK">>
            ),
            ?assertEqual(3, maps:get(sum, Request)),
            ?assertEqual(
                [0, 64, 256, 1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216],
                maps:get(explicit_bounds, Request)
            ),
            Response = point(
                Histograms, 'rpc.server.response.size', <<"test.Metrics/Record">>, <<"OK">>
            ),
            ?assertEqual(5, maps:get(sum, Response))
        after
            ok = trevrpc_opentelemetry:detach_metrics()
        end,
        ?assertEqual({error, not_found}, trevrpc_opentelemetry:detach_metrics()),
        %% Detached, nothing more is recorded.
        stop(meta(<<"/test.Metrics/Detached">>, true, ok), #{}),
        ?assertEqual(
            [],
            [
                P
             || #{attributes := #{'rpc.method' := <<"test.Metrics/Detached">>}} =
                    P <- maps:get('rpc.server.call.duration', histograms(), [])
            ]
        )
    end).

%% Every transport's measurements say which it was, and what network
%% transport that is, apart from each other.
metrics_have_the_transport_test() ->
    exporting(fun() ->
        ok = trevrpc_opentelemetry:attach_metrics(),
        try
            Method = <<"/test.Metrics/Transport">>,
            [
                stop(meta(Method, true, ok, Transport), #{request_body_len => 1})
             || {Transport, _, _} <- transports()
            ],
            Points = [
                Point
             || #{attributes := #{'rpc.method' := <<"test.Metrics/Transport">>}} =
                    Point <- maps:get('rpc.server.request.size', histograms())
            ],
            ?assertEqual(
                lists:sort([{Network, Name} || {_, Name, Network} <- transports()]),
                lists:sort([
                    {maps:get('network.transport', A), maps:get('trevrpc.transport', A)}
                 || #{attributes := A} <- Points
                ])
            ),
            [?assertMatch(#{count := 1, sum := 1}, Point) || Point <- Points]
        after
            ok = trevrpc_opentelemetry:detach_metrics()
        end
    end).

%% A meter of the options' replaces this package's.
meter_option_test() ->
    exporting(fun() ->
        Scope = opentelemetry:instrumentation_scope(<<"other_meter">>, <<"1.0.0">>, undefined),
        ok = trevrpc_opentelemetry:attach_metrics(#{
            meter => opentelemetry_experimental:get_meter(Scope)
        }),
        try
            stop(meta(<<"/test.Metrics/Meter">>, true, ok), #{})
        after
            ok = trevrpc_opentelemetry:detach_metrics()
        end,
        Points = [
            Point
         || #{
                record := metric,
                name := 'rpc.server.call.duration',
                scope := {instrumentation_scope, <<"other_meter">>, _, _},
                data := #{record := histogram, datapoints := Points0}
            } <- metrics(),
            #{attributes := #{'rpc.method' := <<"test.Metrics/Meter">>}} =
                Point <- Points0
        ],
        ?assertMatch([#{count := 1}], Points)
    end).

%%% A server and a client

routes() ->
    #{
        %% Starts a span of its own in the call's span, and answers with
        %% the baggage it got.
        ?ECHO => #{
            kind => unary,
            handler => fun(_Request, _Call) ->
                Tracer = opentelemetry:get_tracer(test),
                otel_tracer:with_span(Tracer, <<"handler">>, #{}, fun(_) -> ok end),
                {ok, term_to_binary(otel_baggage:get_all())}
            end
        },
        ?FAIL => #{
            kind => unary,
            handler => fun(_Request, _Call) ->
                {error, trevrpc_status:new(internal, <<"database is down">>)}
            end
        },
        ?CRASH => #{kind => unary, handler => fun(_Request, _Call) -> error(crashed) end}
    }.

log(#{msg := {report, #{phase := handler_panic}}, meta := Meta}, _Config) ->
    case whereis(?EXPORTS) of
        undefined -> ok;
        Pid -> Pid ! {handler_panic, Meta}
    end;
log(_Event, _Config) ->
    ok.

%% Sends Test the method of a call that stopped, and the process that
%% emitted its event, which runs the metrics' handler too.
stopped(_Event, _Measurements, #{method := Method}, Test) ->
    Test ! {stopped, Method, self()},
    ok.

%% Waits until the metrics have recorded a call to Method: for its stop
%% event, then for the process that emitted it to be done with the event,
%% and so with every handler of it, whatever their order.
recorded(Method) ->
    receive
        {stopped, Method, Emitter} ->
            try sys:get_state(Emitter) of
                _ -> ok
            catch
                %% Gone, so done with it.
                exit:_ -> ok
            end
    after 5000 -> error({no_stop, Method})
    end.

%% Runs Test with a channel to a server that traces its calls, over
%% `Transport': `quic', or `tcp', QMux over TLS.
with_server(Transport, Options, Test) ->
    Credentials = credentials(),
    {ok, Server} = trevrpc_server:start(#{
        ip => {127, 0, 0, 1},
        cert => maps:get(cert, Credentials),
        key => maps:get(key, Credentials),
        tcp => Transport =:= tcp,
        routes => routes(),
        telemetry => true,
        interceptors => [trevrpc_opentelemetry:interceptor(Options)]
    }),
    {ok, Port} = trevrpc_server:port(Server),
    TcpPort =
        case Transport of
            tcp -> element(2, trevrpc_server:tcp_port(Server));
            quic -> Port
        end,
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => Port,
        tcp_port => TcpPort,
        transport => Transport,
        server_name => "localhost",
        cacerts => maps:get(cacerts, Credentials)
    }),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 30000),
        Test(Channel)
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% A self-signed certificate for localhost.
credentials() ->
    San = {'Extension', {2, 5, 29, 17}, false, [{dNSName, "localhost"}]},
    #{cert := Cert, key := Key} = public_key:pkix_test_root_cert("localhost", [
        {key, {namedCurve, secp256r1}}, {digest, sha256}, {extensions, [San]}
    ]),
    #{cert => Cert, key => Key, cacerts => [Cert]}.

server_and_client_test_() ->
    [
        {"over QUIC", {timeout, 60, fun() -> server_and_client(quic, <<"quic">>, <<"quic">>) end}},
        {"over QMux", {timeout, 60, fun() -> server_and_client(tcp, <<"qmux">>, <<"tcp">>) end}}
    ].

%% Over `Transport', whose calls the server names `Name', with the
%% network.transport `Network'.
server_and_client(Transport, Name, Network) ->
    exporting(fun() ->
        ok = trevrpc_opentelemetry:attach_metrics(),
        ok = telemetry:attach(
            ?MODULE, [trevrpc, server, call, stop], fun ?MODULE:stopped/4, self()
        ),
        try
            with_server(Transport, #{trust_remote => true}, fun(Channel) ->
                Tracer = opentelemetry:get_tracer(test),
                Client = otel_tracer:with_span(Tracer, <<"client">>, #{}, fun(SpanCtx) ->
                    otel_baggage:set(<<"user">>, <<"alice">>),
                    {ok, Reply, _} = trevrpc_client:unary(
                        Channel,
                        ?ECHO,
                        <<"hi">>,
                        trevrpc_opentelemetry:propagate(#{timeout => 5000})
                    ),
                    ?assertMatch(#{<<"user">> := {<<"alice">>, _}}, binary_to_term(Reply)),
                    {error, Status} = trevrpc_client:unary(
                        Channel,
                        ?FAIL,
                        <<"hi">>,
                        trevrpc_opentelemetry:propagate(#{timeout => 5000})
                    ),
                    ?assertEqual(<<"internal server error">>, trevrpc_status:message(Status)),
                    ok = logger:add_handler(?MODULE, ?MODULE, #{}),
                    try
                        {error, _} = trevrpc_client:unary(
                            Channel,
                            ?CRASH,
                            <<"hi">>,
                            trevrpc_opentelemetry:propagate(#{timeout => 5000})
                        )
                    after
                        ok = logger:remove_handler(?MODULE)
                    end,
                    {error, Unknown} = trevrpc_client:unary(
                        Channel, <<"/test.Otel/Unknown">>, <<"hi">>, #{timeout => 5000}
                    ),
                    ?assertEqual(unimplemented, trevrpc_status:code(Unknown)),
                    SpanCtx
                end),

                %% The server spans continue the client's trace, and the
                %% handler's span is a child of its call's.
                Handler = span(<<"handler">>),
                Echo = span(<<"test.Otel/Echo">>),
                ?assertEqual(otel_span:trace_id(Client), maps:get(trace_id, Echo)),
                ?assertEqual(otel_span:span_id(Client), maps:get(parent_span_id, Echo)),
                ?assertEqual(maps:get(span_id, Echo), maps:get(parent_span_id, Handler)),
                ?assertMatch(
                    #{
                        'client.address' := <<"127.0.0.1">>,
                        'client.port' := _,
                        'rpc.response.status_code' := <<"OK">>,
                        'network.transport' := Network,
                        'trevrpc.transport' := Name
                    },
                    attributes(Echo)
                ),
                Fail = span(<<"test.Otel/Fail">>),
                ?assertMatch(
                    #{'network.transport' := Network, 'trevrpc.transport' := Name},
                    attributes(Fail)
                ),
                ?assertEqual(otel_span:span_id(Client), maps:get(parent_span_id, Fail)),
                [Event] = records(otel_events:list(maps:get(events, Fail))),
                ?assertMatch(
                    #{'exception.message' := <<"database is down">>},
                    otel_attributes:map(maps:get(attributes, Event))
                ),

                %% The report of the handler's crash names the span of
                %% its call.
                Crash = span(<<"test.Otel/Crash">>),
                receive
                    {handler_panic, #{otel_trace_id := TraceId, otel_span_id := SpanId}} ->
                        ?assertEqual(
                            maps:get(trace_id, Crash),
                            binary_to_integer(iolist_to_binary(TraceId), 16)
                        ),
                        ?assertEqual(
                            maps:get(span_id, Crash),
                            binary_to_integer(iolist_to_binary(SpanId), 16)
                        )
                after 5000 -> error(no_report)
                end,

                %% The metrics record every call, the one to a method the
                %% server does not have included, which has no span to
                %% wait for.
                ok = recorded(<<"/test.Otel/Unknown">>),
                Histograms = histograms(),
                ?assertMatch(
                    #{
                        count := 1,
                        sum := 2,
                        attributes := #{'network.transport' := Network, 'trevrpc.transport' := Name}
                    },
                    point(Histograms, 'rpc.server.request.size', <<"test.Otel/Echo">>, <<"OK">>)
                ),
                ?assertMatch(
                    #{
                        count := 1,
                        attributes := #{'network.transport' := Network, 'trevrpc.transport' := Name}
                    },
                    point(
                        Histograms, 'rpc.server.call.duration', <<"test.Otel/Fail">>, <<"INTERNAL">>
                    )
                ),
                ?assertMatch(
                    #{
                        count := 1,
                        attributes := #{'network.transport' := Network, 'trevrpc.transport' := Name}
                    },
                    point(Histograms, 'rpc.server.call.duration', <<"_OTHER">>, <<"UNIMPLEMENTED">>)
                )
            end)
        after
            ok = telemetry:detach(?MODULE),
            ok = trevrpc_opentelemetry:detach_metrics()
        end
    end).
