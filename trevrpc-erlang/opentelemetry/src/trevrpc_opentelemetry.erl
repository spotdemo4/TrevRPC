%% @doc OpenTelemetry for TrevRPC servers and clients, following the
%% semantic conventions for RPC with `rpc.system.name' `trevrpc':
%%
%% <ul>
%% <li>{@link attach_metrics/1} records the duration of every call a server
%%   handles, and the sizes of its request and response bodies.</li>
%% <li>{@link interceptor/1} traces each call a server's handlers serve in a
%%   server span.</li>
%% <li>{@link propagate/2} sends the trace context of a client call to the
%%   server.</li>
%% </ul>
%%
%% ```
%% ok = trevrpc_opentelemetry:attach_metrics(),
%% {ok, Server} = trevrpc_server:start(#{
%%     %% ...
%%     telemetry => true,
%%     %% First, so that its span covers the interceptors after it.
%%     interceptors => [trevrpc_opentelemetry:interceptor()]
%% }),
%%
%% %% On clients, and in handlers that call other servers:
%% {ok, Reply, _} = trevrpc_client:unary(Channel, Method, Request,
%%     trevrpc_opentelemetry:propagate(#{timeout => 5000})).
%% '''
%%
%% Each uses this package's tracer and meter from the global providers, and
%% the global propagator, unless its options give others. Start the SDKs,
%% `opentelemetry' and `opentelemetry_experimental', before a server takes
%% calls and before {@link attach_metrics/1} runs, as an application that
%% depends on them does: the API caches the tracer and the meter it finds,
%% and without an SDK they do nothing. The interceptor looks its tracer and
%% propagator up for each call, so it can be made before then.
%%
%% It is a separate package so that TrevRPC itself does not depend on
%% OpenTelemetry. The metrics use `opentelemetry_api_experimental', as
%% OpenTelemetry for Erlang has no stable metrics API yet. For server
%% diagnostics, see the `logger' reports of {@link trevrpc_log}: a handler's
%% crash is logged from its call's process, whose `logger' metadata carries
%% the trace and span IDs of its span.
-module(trevrpc_opentelemetry).

-export([interceptor/0, interceptor/1]).
-export([attach_metrics/0, attach_metrics/1, detach_metrics/0]).
-export([propagate/1, propagate/2]).
-export([status_code/1, server_error/1, network_transport/1]).

%% The telemetry handler of attach_metrics/1.
-export([handle_stop/4]).

-export_type([options/0]).

%% Options of `interceptor/1', `attach_metrics/1' and `propagate/2'. Each
%% uses only the options that apply to it:
%%
%% <ul>
%% <li>`tracer', the tracer the interceptor starts spans with, such as one
%%   from a tracer provider other than the global one, instead of this
%%   package's tracer from the global provider.</li>
%% <li>`meter', the meter the metrics record with, instead of this
%%   package's meter from the global provider.</li>
%% <li>`propagator', the text map propagator that `propagate/2' injects
%%   trace context into request metadata with and the interceptor extracts
%%   it with, instead of the global injector and extractor, which the SDK
%%   sets from its `text_map_propagators' (trace context and baggage by
%%   default).</li>
%% <li>`trust_remote': whether the interceptor continues the trace a client
%%   propagated, `false' by default. With `true', each server span is a
%%   child of the client's span, and the handler's context carries the
%%   client's baggage. With `false', as suits a public API, a server span
%%   links to the client's span instead, keeping the parent it was started
%%   in, the span of an earlier interceptor if there is one and a new trace
%%   otherwise, and the client's baggage is dropped, so clients cannot
%%   choose the trace a server records its work in, or its sampling.</li>
%% </ul>
-type options() :: #{
    tracer => opentelemetry:tracer(),
    meter => opentelemetry_experimental:meter(),
    propagator => otel_propagator:t(),
    trust_remote => boolean()
}.

%% The value of the rpc.system.name attribute of TrevRPC calls.
-define(SYSTEM_NAME, <<"trevrpc">>).
%% The rpc.method of a call to a method the server does not register, whose
%% name the client chose.
-define(OTHER_METHOD, <<"_OTHER">>).
%% The schema of the semantic conventions the attributes follow.
-define(SCHEMA_URL, <<"https://opentelemetry.io/schemas/1.43.0">>).
%% The name of the tracer and meter of this package, which is its
%% application's.
-define(APPLICATION, trevrpc_opentelemetry).
-define(HANDLER, {?MODULE, metrics}).
-define(STOP, [trevrpc, server, call, stop]).

-define(DURATION, 'rpc.server.call.duration').
-define(REQUEST_SIZE, 'rpc.server.request.size').
-define(RESPONSE_SIZE, 'rpc.server.response.size').
%% The bucket boundaries of rpc.server.call.duration in seconds, which the
%% semantic conventions advise.
-define(DURATION_BUCKETS, [
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10
]).
%% The bucket boundaries of the body size histograms, in bytes.
-define(SIZE_BUCKETS, [
    0,
    64,
    256,
    1 bsl 10,
    4 bsl 10,
    16 bsl 10,
    64 bsl 10,
    256 bsl 10,
    1 bsl 20,
    4 bsl 20,
    16 bsl 20
]).

%%% Traces

%% @equiv interceptor(#{})
-spec interceptor() -> trevrpc_server:interceptor().
interceptor() ->
    interceptor(#{}).

%% @doc An interceptor (see {@link trevrpc_server:interceptor()}) that
%% traces each call a handler serves in a server span, which is the current
%% span of the call's process, so that the spans the handler starts, and the
%% calls it makes with {@link propagate/2}, belong to it.
%%
%% The span is named after the method, `package.Service/Method', and has
%% the attributes `rpc.system.name' (`trevrpc'), `rpc.method',
%% `network.transport' and `trevrpc.transport' (see {@link
%% network_transport/1}) and, when the transport knows the client's address,
%% `client.address' and `client.port'. When the call ends it gets `rpc.response.status_code',
%% and an error status and `error.type' when the code means the server
%% failed (see {@link server_error/1}); the status's message is recorded on
%% the span as an `exception' event then, so the trace says why the call
%% failed even when the caller was only told "internal server error". The
%% span's status description is the status code, which is all the caller
%% learns. A streaming call ends when its response stream does.
%%
%% A client's trace context is extracted from the request metadata, and
%% only continued with `trust_remote' (see {@link options()}).
%%
%% Install it first in the server's `interceptors', so that its span covers
%% the interceptors after it. Calls the server rejects before handlers run,
%% such as those the authorizer denies, have no span; the metrics record
%% them.
-spec interceptor(options()) -> trevrpc_server:interceptor().
interceptor(Options) when is_map(Options) ->
    Tracer = option(tracer, Options, undefined, fun is_module_term/1),
    Propagator = option(propagator, Options, undefined, fun(_) -> true end),
    Trust = option(trust_remote, Options, false, fun is_boolean/1),
    Version = version(),
    fun(Info) -> intercept(Info, Tracer, Version, Propagator, Trust) end.

intercept(Info, Tracer, Version, Propagator, Trust) ->
    #{
        service := Service,
        method_name := Name,
        metadata := Metadata,
        peer := Peer,
        transport := Transport
    } = Info,
    Method = <<Service/binary, "/", Name/binary>>,
    Extractor =
        case Propagator of
            undefined -> opentelemetry:get_text_map_extractor();
            _ -> Propagator
        end,
    Current = otel_ctx:get_current(),
    {Parent, Links} =
        case Trust of
            true ->
                {extract(Current, Extractor, Metadata), []};
            false ->
                %% Extracted apart from the current context, so that only
                %% the client's span is linked.
                Remote = otel_tracer:current_span_ctx(extract(otel_ctx:new(), Extractor, Metadata)),
                case otel_span:is_valid(Remote) of
                    true -> {Current, [opentelemetry:link(Remote)]};
                    false -> {Current, []}
                end
        end,
    Span = otel_tracer:start_span(Parent, tracer(Tracer, Version), Method, #{
        kind => server,
        attributes => peer_attributes(
            Peer,
            transport_attributes(Transport, #{
                'rpc.system.name' => ?SYSTEM_NAME, 'rpc.method' => Method
            })
        ),
        links => Links
    }),
    _ = otel_ctx:attach(Parent),
    %% Also puts its IDs in the process's logger metadata.
    _ = otel_tracer:set_current_span(Span),
    {ok, fun(Finished) -> finish(Span, Finished) end}.

extract(Ctx, Extractor, Metadata) ->
    otel_propagator_text_map:extract_to(
        Ctx, Extractor, Metadata, fun maps:keys/1, fun metadata_get/2
    ).

%% Metadata keys are lowercase, as propagators' keys are.
metadata_get(Key, Metadata) ->
    maps:get(trevrpc_metadata:normalize_key(Key), Metadata, undefined).

metadata_set(Key, Value, Metadata) ->
    Metadata#{trevrpc_metadata:normalize_key(Key) => Value}.

peer_attributes(undefined, Attributes) ->
    Attributes;
peer_attributes({Address, Port}, Attributes) ->
    Attributes#{
        'client.address' => list_to_binary(inet:ntoa(Address)), 'client.port' => Port
    }.

%% The attributes of the transport a call came in on, which spans and
%% metrics share.
transport_attributes(Transport, Attributes) ->
    Attributes#{
        'network.transport' => network_transport(Transport),
        'trevrpc.transport' => atom_to_binary(Transport)
    }.

%% The API caches the tracer, so looking it up for each call is cheap.
tracer(undefined, Version) ->
    opentelemetry:get_tracer(?APPLICATION, Version, ?SCHEMA_URL);
tracer(Tracer, _Version) ->
    Tracer.

finish(Span, #{status := Status}) ->
    Code = trevrpc_status:code(Status),
    Name = status_code(Code),
    _ = otel_span:set_attribute(Span, 'rpc.response.status_code', Name),
    case server_error(Code) of
        true ->
            _ = otel_span:set_attribute(Span, 'error.type', Name),
            _ = otel_span:set_status(Span, error, Name),
            case trevrpc_status:message(Status) of
                <<>> ->
                    ok;
                Message ->
                    _ = otel_span:add_event(Span, exception, #{
                        'exception.type' => <<"trevrpc.Status">>,
                        'exception.message' => Message
                    }),
                    ok
            end;
        false ->
            ok
    end,
    _ = otel_span:end_span(Span),
    ok.

%%% Metrics

%% @equiv attach_metrics(#{})
-spec attach_metrics() -> ok | {error, already_exists}.
attach_metrics() ->
    attach_metrics(#{}).

%% @doc Records, for every call a server started with `telemetry => true'
%% handles, including the calls it rejects before a handler runs:
%%
%% <ul>
%% <li>`rpc.server.call.duration', the duration of the call in
%%   seconds;</li>
%% <li>`rpc.server.request.size' and `rpc.server.response.size', the sizes
%%   in bytes of the request and response bodies the `[trevrpc, server,
%%   call, stop]' event reports (see {@link trevrpc_telemetry}), under the
%%   names earlier versions of the semantic conventions gave them.</li>
%% </ul>
%%
%% Each measurement has the attributes `rpc.system.name' (`trevrpc'),
%% `rpc.method' (`package.Service/Method', or `_OTHER' for a method the
%% server does not register, so clients cannot add attribute values) and
%% `rpc.response.status_code' (such as `NOT_FOUND'), `network.transport' and
%% `trevrpc.transport' (see {@link network_transport/1}), and `error.type',
%% the status code, when the code means the server failed (see {@link
%% server_error/1}).
%%
%% It attaches a `telemetry' handler, which records the calls of every
%% server in the node, and creates the instruments with the `meter' option,
%% or this package's meter from the global provider, so run it once the
%% metrics SDK has started. It fails with `already_exists' when the metrics are
%% attached already; see {@link detach_metrics/0}.
-spec attach_metrics(options()) -> ok | {error, already_exists}.
attach_metrics(Options) when is_map(Options) ->
    Meter =
        case option(meter, Options, undefined, fun is_module_term/1) of
            undefined ->
                opentelemetry_experimental:get_meter(
                    opentelemetry:instrumentation_scope(
                        atom_to_binary(?APPLICATION), version(), ?SCHEMA_URL
                    )
                );
            Given ->
                Given
        end,
    histogram(
        Meter,
        ?DURATION,
        <<"Measures the duration of an incoming Remote Procedure Call (RPC).">>,
        s,
        ?DURATION_BUCKETS
    ),
    histogram(
        Meter, ?REQUEST_SIZE, <<"Measures the size of RPC request bodies.">>, 'By', ?SIZE_BUCKETS
    ),
    histogram(
        Meter, ?RESPONSE_SIZE, <<"Measures the size of RPC response bodies.">>, 'By', ?SIZE_BUCKETS
    ),
    telemetry:attach(?HANDLER, ?STOP, fun ?MODULE:handle_stop/4, Meter).

histogram(Meter, Name, Description, Unit, Buckets) ->
    _ = otel_meter:create_histogram(Meter, Name, #{
        description => Description,
        unit => Unit,
        advisory_params => #{explicit_bucket_boundaries => Buckets}
    }),
    ok.

%% @doc Stops recording the metrics that {@link attach_metrics/1} records.
-spec detach_metrics() -> ok | {error, not_found}.
detach_metrics() ->
    telemetry:detach(?HANDLER).

%% @private Records a call's measurements.
-spec handle_stop(telemetry:event_name(), map(), map(), opentelemetry_experimental:meter()) -> ok.
handle_stop(_Event, Measurements, Meta, Meter) ->
    #{
        duration := Elapsed,
        request_body_len := RequestBytes,
        response_body_len := ResponseBytes
    } = Measurements,
    Attributes = metric_attributes(Meta),
    %% The connection's process emits the event, so there is no context of
    %% the call's to take exemplars from.
    Ctx = otel_ctx:new(),
    Seconds = erlang:convert_time_unit(Elapsed, native, nanosecond) / 1.0e9,
    _ = otel_meter:record(Ctx, Meter, ?DURATION, Seconds, Attributes),
    _ = otel_meter:record(Ctx, Meter, ?REQUEST_SIZE, RequestBytes, Attributes),
    _ = otel_meter:record(Ctx, Meter, ?RESPONSE_SIZE, ResponseBytes, Attributes),
    ok.

metric_attributes(#{status := Status, transport := Transport} = Meta) ->
    Code = trevrpc_status:code(Status),
    Name = status_code(Code),
    Method =
        case Meta of
            #{registered := true, service := Service, method_name := MethodName} ->
                <<Service/binary, "/", MethodName/binary>>;
            _ ->
                ?OTHER_METHOD
        end,
    Attributes = transport_attributes(Transport, #{
        'rpc.system.name' => ?SYSTEM_NAME,
        'rpc.method' => Method,
        'rpc.response.status_code' => Name
    }),
    case server_error(Code) of
        true -> Attributes#{'error.type' => Name};
        false -> Attributes
    end.

%%% Propagation

%% @equiv propagate(CallOptions, #{})
-spec propagate(trevrpc_client:options()) -> trevrpc_client:options().
propagate(CallOptions) ->
    propagate(CallOptions, #{}).

%% @doc Adds the trace context of the current context, and its baggage, to
%% the `metadata' of a client call's options, with the `propagator' of
%% `Options', or the global injector:
%%
%% ```
%% trevrpc_client:unary(Channel, Method, Request, trevrpc_opentelemetry:propagate(#{}))
%% '''
%%
%% A server whose interceptor trusts it (see `trust_remote' in {@link
%% options()}) continues the trace.
-spec propagate(trevrpc_client:options(), options()) -> trevrpc_client:options().
propagate(CallOptions, Options) when is_map(CallOptions), is_map(Options) ->
    Injector =
        case option(propagator, Options, undefined, fun(_) -> true end) of
            undefined -> opentelemetry:get_text_map_injector();
            Propagator -> Propagator
        end,
    Metadata = otel_propagator_text_map:inject_from(
        otel_ctx:get_current(), Injector, maps:get(metadata, CallOptions, #{}), fun metadata_set/3
    ),
    CallOptions#{metadata => Metadata}.

%%% Status codes

%% @doc The `rpc.response.status_code' value of a code, named as gRPC
%% names its codes, such as `NOT_FOUND'.
-spec status_code(trevrpc_status:code()) -> binary().
status_code(Code) ->
    list_to_binary(string:uppercase(atom_to_list(Code))).

%% @doc Whether a code means the server failed, rather than the client or
%% the call: a server span with one has an error status, and its
%% measurements an `error.type', as the semantic conventions for gRPC
%% servers specify for the same codes.
-spec server_error(trevrpc_status:code()) -> boolean().
server_error(unknown) -> true;
server_error(deadline_exceeded) -> true;
server_error(unimplemented) -> true;
server_error(internal) -> true;
server_error(unavailable) -> true;
server_error(data_loss) -> true;
server_error(_) -> false.

%%% Transports

%% @doc The `network.transport' value of a transport (see {@link
%% trevrpc:transport()}): `<<"quic">>' for those that travel over QUIC,
%% `quic', `http3' and `webtransport', and `<<"tcp">>' for the TCP
%% fallbacks, `qmux', `http2' and `websocket'. Spans and measurements have
%% the TrevRPC transport's own name too, as `trevrpc.transport'.
-spec network_transport(trevrpc:transport()) -> binary().
network_transport(quic) -> <<"quic">>;
network_transport(http3) -> <<"quic">>;
network_transport(webtransport) -> <<"quic">>;
network_transport(qmux) -> <<"tcp">>;
network_transport(http2) -> <<"tcp">>;
network_transport(websocket) -> <<"tcp">>.

%%% Options

option(Key, Options, Default, Valid) ->
    case Options of
        #{Key := Value} ->
            case Valid(Value) of
                true -> Value;
                false -> error({invalid_option, Key})
            end;
        _ ->
            Default
    end.

%% A tracer or a meter: its API module, and the module's term.
is_module_term({Module, _}) -> is_atom(Module);
is_module_term(_) -> false.

%% This package's version, the version of its tracer and meter.
version() ->
    _ = application:load(?APPLICATION),
    case application:get_key(?APPLICATION, vsn) of
        {ok, Version} -> list_to_binary(Version);
        undefined -> undefined
    end.
