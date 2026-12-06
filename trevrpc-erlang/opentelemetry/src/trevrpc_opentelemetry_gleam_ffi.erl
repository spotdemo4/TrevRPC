%% The Gleam binding's calls into trevrpc_opentelemetry.
-module(trevrpc_opentelemetry_gleam_ffi).
-moduledoc false.

-export([interceptor/1, attach_metrics/0, detach_metrics/0, inject/1]).

-spec interceptor({options, boolean()}) -> trevrpc_server:interceptor().
interceptor({options, TrustRemote}) ->
    trevrpc_opentelemetry:interceptor(#{trust_remote => TrustRemote}).

-spec attach_metrics() -> {ok, nil} | {error, nil}.
attach_metrics() ->
    case trevrpc_opentelemetry:attach_metrics() of
        ok -> {ok, nil};
        {error, already_exists} -> {error, nil}
    end.

-spec detach_metrics() -> nil.
detach_metrics() ->
    _ = trevrpc_opentelemetry:detach_metrics(),
    nil.

-spec inject(trevrpc_metadata:metadata()) -> trevrpc_metadata:metadata().
inject(Metadata) ->
    #{metadata := Injected} = trevrpc_opentelemetry:propagate(#{metadata => Metadata}),
    Injected.
