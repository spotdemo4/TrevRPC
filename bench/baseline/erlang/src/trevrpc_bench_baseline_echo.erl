-module(trevrpc_bench_baseline_echo).
-moduledoc """
`trevrpc.interop.v1.Echo` as interop/README.md describes it, as a grpcbox
service: grpcbox calls each method's snake-cased function.
""".

-export([unary/2, client_stream/2, server_stream/2, bidi/2]).

-define(SUFFIX, <<"interop-suffix">>).

-doc """
Echoes the message, with the `interop-suffix` metadata value appended, or
fails with `fail_code`.
""".
-spec unary(ctx:t(), interop_pb:echo_request()) ->
    {ok, interop_pb:echo_response(), ctx:t()} | {grpc_error, {binary(), binary()}}.
unary(_Ctx, #{fail_code := Code} = Request) when Code =/= 0 ->
    {grpc_error, status(Request)};
unary(Ctx, Request) ->
    Suffix = maps:get(?SUFFIX, grpcbox_metadata:from_incoming_ctx(Ctx), <<>>),
    {ok, #{message => <<(maps:get(message, Request, <<>>))/binary, Suffix/binary>>, index => 0},
        Ctx}.

-doc """
Reads every request, then answers with their messages concatenated and
their count, or fails with the first `fail_code`.
""".
-spec client_stream(reference(), grpcbox_stream:t()) ->
    {ok, interop_pb:echo_response(), grpcbox_stream:t()}.
client_stream(Ref, Stream) ->
    client_stream(Ref, Stream, [], 0).

client_stream(Ref, Stream, Messages, Count) ->
    receive
        {Ref, eos} ->
            Message = iolist_to_binary(lists:reverse(Messages)),
            {ok, #{message => Message, index => Count}, Stream};
        {Ref, #{fail_code := Code} = Request} when Code =/= 0 ->
            fail(Request);
        {Ref, Request} ->
            client_stream(Ref, Stream, [maps:get(message, Request, <<>>) | Messages], Count + 1)
    end.

-doc """
Sends `count` echoes of the message, then ends with `fail_code` if it is
set.
""".
-spec server_stream(interop_pb:echo_request(), grpcbox_stream:t()) -> ok.
server_stream(Request, Stream) ->
    Message = maps:get(message, Request, <<>>),
    lists:foreach(
        fun(Index) -> grpcbox_stream:send(#{message => Message, index => Index}, Stream) end,
        lists:seq(0, maps:get(count, Request, 0) - 1)
    ),
    case Request of
        #{fail_code := Code} when Code =/= 0 -> fail(Request);
        #{} -> ok
    end.

-doc """
Answers the i-th request with `max(count, 1)` echoes of index i, or ends
with its `fail_code`.
""".
-spec bidi(reference(), grpcbox_stream:t()) -> ok.
bidi(Ref, Stream) ->
    bidi(Ref, Stream, 0).

bidi(Ref, Stream, Index) ->
    receive
        {Ref, eos} ->
            ok;
        {Ref, #{fail_code := Code} = Request} when Code =/= 0 ->
            fail(Request);
        {Ref, Request} ->
            Response = #{message => maps:get(message, Request, <<>>), index => Index},
            lists:foreach(
                fun(_) -> grpcbox_stream:send(Response, Stream) end,
                lists:seq(1, max(maps:get(count, Request, 0), 1))
            ),
            bidi(Ref, Stream, Index + 1)
    end.

status(Request) ->
    {integer_to_binary(maps:get(fail_code, Request)), maps:get(fail_message, Request, <<>>)}.

%% Ends a streaming call with the request's status: grpcbox ends the stream
%% with the status a handler exits with.
-spec fail(interop_pb:echo_request()) -> no_return().
fail(Request) ->
    {Status, Message} = status(Request),
    grpcbox_stream:error(Status, Message).
