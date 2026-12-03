-module(trevrpc_opentelemetry_test_ffi).

-export([in_span/1]).

in_span(Body) ->
    Tracer = opentelemetry:get_tracer(test),
    otel_tracer:with_span(Tracer, <<"gleam">>, #{}, fun(_) ->
        otel_baggage:set(<<"user">>, <<"alice">>),
        Body()
    end).
