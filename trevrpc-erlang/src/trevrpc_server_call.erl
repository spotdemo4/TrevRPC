%% The process of one server call: reads and checks the stream's
%% REQUEST, runs the handler, and writes the response.
%%
%% Once admitted, a call is authorized, if the server has an authorizer,
%% before its method is looked up, so that a call the authorizer rejects
%% learns nothing about which methods exist; then the interceptors run,
%% immediately before the handler. The finish functions they register are
%% kept by the connection, which runs them once the call ended, however it
%% ended: this process reports the status it wrote.
%%
%% `trevrpc_server_conn` starts it as soon as the stream opens and routes
%% the stream's events to it. Once the REQUEST passed its checks, the call
%% asks the connection to admit it (`trevrpc_server_conn:admit/4`),
%% which takes its slot in the server's request limit and, for its deadline,
%% stops it if it runs too long. A stream refused before then ends with a
%% lone STATUS the call writes. Reading the REQUEST here, with the stream's
%% flow control and credit, keeps that work and the blocking calls into the
%% transport out of the connection process, which every call goes through.
-module(trevrpc_server_call).
-moduledoc false.

-include("trevrpc_call.hrl").

-export([start/1, status_frame/2]).

-define(CANCELLED, 1).
%% How long a terminal STATUS may wait for the send queue to drain.
-define(STATUS_TIMEOUT, 30000).

-doc """
Starts the process of the call on stream `Id` of connection
`Transport`, whose events `Router`, the caller, routes to it tagged with
`Ref`, linked to and monitored by the caller. The connection stops its
calls when it exits however it can; if it is killed, the link takes them
down too, unless a handler traps exits, which then only gets an `'EXIT'`
message.
""".
-spec start(map()) -> {pid(), reference()}.
start(Spec) ->
    {Pid, Monitor} = spawn_opt(fun() -> run(Spec) end, [link, monitor]),
    {Pid, Monitor}.

run(#{transport := Transport, id := Id, ref := Ref, router := Router, config := Config} = Spec) ->
    #{
        max_frame_size := MaxFrame,
        max_stream_body_size := MaxBody,
        initial_request_timeout := Initial
    } = Config,
    Stream = trevrpc_stream:new(
        Transport, Id, Ref, Router, trevrpc_frame:reader(MaxFrame, #{max_bytes => MaxBody})
    ),
    Sets = connection_sets(Transport, Router, maps:get(connection_metadata, Spec, undefined)),
    Started = maps:get(started, Spec),
    Peer = maps:get(peer, Spec, undefined),
    TransportName = maps:get(transport_name, Spec),
    Handshake =
        case Spec of
            #{handshake := pending} -> {pending, Router, Transport};
            #{} -> complete
        end,
    case request(Stream, deadline(Initial), Config, {Sets, Handshake}) of
        {ok, Checked, Next} ->
            admit(
                Checked#{
                    peer => Peer,
                    transport => TransportName,
                    stats => maps:get(stats, Spec, undefined),
                    started => Started
                },
                Next,
                Router,
                Config
            );
        {error, Status, Next} ->
            case trevrpc_server_conn:finish(Router, Id, Ref) of
                ok -> lone_status(Status, Next, MaxFrame);
                cancelled -> ok
            end;
        {invalid, Status, Next, Payload} ->
            %% A REQUEST came, so the call counts, as one rejected before a
            %% handler ran.
            case trevrpc_server_conn:finish(Router, Id, Ref) of
                ok ->
                    lone_status(Status, Next, MaxFrame),
                    trevrpc_telemetry:rejected(
                        Started, rejected_meta(Payload, Config, Peer, TransportName), Status
                    );
                cancelled ->
                    ok
            end;
        gone ->
            ok
    end.

deadline(infinity) -> infinity;
deadline(Timeout) -> erlang:monotonic_time(millisecond) + Timeout.

%% Where the call finds the connection metadata sets of its connection:
%% native QUIC connections, QMux sessions and WebTransport sessions keep
%% them, in a table their connection process owns once it stored one, which
%% calls read without going through that process; the HTTP mapping keeps
%% none, since a proxy may share one connection between clients.
connection_sets(Transport, Router, Table) ->
    case trevrpc_transport:kind(Transport) of
        Kind when Kind =:= quic; Kind =:= qmux; Kind =:= wt -> {Router, Table};
        _ -> none
    end.

%% The stream's REQUEST, checked, within the initial request timeout. A
%% stream the peer reset, or whose connection closed, is gone: the
%% connection ends the call itself.
request(Stream, Deadline, Config, Connection) ->
    case trevrpc_stream:next_frame(Stream, Deadline) of
        {ok, {request, Payload}, Next} ->
            case check_request(Payload, Config, Connection) of
                {ok, Checked} -> {ok, Checked, Next};
                {error, Status} -> {invalid, Status, Next, Payload}
            end;
        {ok, {Type, _}, Next} ->
            {error,
                invalid_status(
                    iolist_to_binary(
                        io_lib:format("request stream must start with REQUEST, not ~s", [
                            trevrpc_frame:name(Type)
                        ])
                    )
                ),
                Next};
        {datagram, _Messages, Next} ->
            %% Datagrams are read only once the call took its flow.
            request(Next, Deadline, Config, Connection);
        {eof, Next} ->
            {error, invalid_status(<<"request stream ended before REQUEST">>), Next};
        {error, truncated, Next} ->
            {error, invalid_status(<<"request stream ended inside a frame">>), Next};
        {error, timeout, Next} ->
            {error, trevrpc_status:new(deadline_exceeded, <<"initial request frame timeout">>),
                Next};
        {error, {frame_too_large, Length}, Next} ->
            {error,
                trevrpc_status:new(
                    resource_exhausted,
                    iolist_to_binary(
                        io_lib:format("frame length ~b exceeds maximum ~b", [
                            Length, maps:get(max_frame_size, Config)
                        ])
                    )
                ),
                Next};
        {error, {body_too_large, Max}, Next} ->
            {error,
                trevrpc_status:new(
                    resource_exhausted,
                    iolist_to_binary(
                        io_lib:format("request stream exceeded maximum body size of ~b bytes", [
                            Max
                        ])
                    )
                ),
                Next};
        {error, _Gone, _Next} ->
            gone
    end.

%% The metadata of the events of a call whose REQUEST failed its checks:
%% what it decodes to, if anything; none without telemetry.
rejected_meta(_Payload, #{telemetry := false}, _Peer, _Transport) ->
    undefined;
rejected_meta(Payload, #{routes := Routes}, Peer, Transport) ->
    case trevrpc_wire:decode_request(Payload) of
        {ok, #{method := Method, kind := Kind}} ->
            trevrpc_telemetry:meta(Method, Kind, is_map_key(Method, Routes), Peer, Transport);
        error ->
            trevrpc_telemetry:meta(<<>>, undefined, false, Peer, Transport)
    end.

%% Checks a REQUEST in the order the Go and Rust servers do, with their
%% messages. Its route is looked up here, but a method the server does not
%% have fails the call only once it was authorized. A call that may have
%% arrived as 0-RTT early data waits for the handshake first, unless its
%% route takes early data.
check_request(Payload, #{routes := Routes} = Config, {Sets, Handshake}) ->
    maybe
        {ok, Request} ?= decode_request(Payload),
        #{method := Method, kind := Kind, stream_compression := Compression} = Request,
        ok ?= check_method(Method),
        ok ?= check_kind(Kind),
        ok ?= check_stream_compression(Compression),
        {ok, Early} ?= hold(Method, Kind, Config, Handshake),
        {ok, Metadata, Confirmed} ?= merge_metadata(Request, Sets),
        ok ?= validate_metadata(Metadata),
        {ok, Timeout} ?= timeout(Request),
        {ok, #{
            request => Request,
            route => route(Method, Kind, Routes),
            metadata => Metadata,
            timeout => Timeout,
            connection_metadata => Confirmed,
            early_data => Early
        }}
    end.

%% Holds a call that may have arrived as 0-RTT early data, which anyone on
%% the path can replay, until the handshake of its connection completes,
%% which a replay never does, unless the server takes early data and the
%% call's route does. Nothing else runs for the call before: not even the
%% connection metadata it offers is stored. Returns whether the call runs
%% from early data: only one that did not wait for a handshake that was
%% still pending.
hold(_Method, _Kind, _Config, complete) ->
    {ok, false};
hold(Method, Kind, Config, {pending, Router, Transport}) ->
    case early_route(Method, Kind, Config) of
        true ->
            %% The handshake may have completed since the connection's
            %% process last heard of it: nothing replayed such a call.
            {ok, handshaking(Transport)};
        false ->
            case held(Method, Router) of
                ok -> {ok, false};
                {error, _} = Error -> Error
            end
    end.

%% Whether the QUIC handshake of `Transport` is still going. The connection's
%% process learns that it completed only after it read the packets of the
%% flight that completed it, which can carry the client's first calls: those
%% were encrypted with keys a replay lacks, so only the QUIC connection's
%% answer, `unknown` until its handshake completed, tells them from 0-RTT
%% data. A connection that cannot answer counts as still handshaking.
handshaking({quic, Conn}) ->
    try quic:early_data_accepted(Conn) of
        unknown -> true;
        _ -> false
    catch
        exit:_ -> true
    end;
handshaking(_Transport) ->
    true.

early_route(Method, Kind, #{early_data := true, routes := Routes}) ->
    case Routes of
        #{Method := #{kind := Kind, early_data := true}} -> true;
        #{} -> false
    end;
early_route(_Method, _Kind, _Config) ->
    false.

held(Method, Router) ->
    trevrpc_log:log(debug, server, early_data_held, #{method => Method}),
    case trevrpc_server_conn:await_handshake(Router) of
        ok ->
            ok;
        closed ->
            %% The connection process kills its calls as it ends, so this is
            %% only for one that ends without.
            {error,
                trevrpc_status:new(
                    unavailable, <<"connection closed before its handshake completed">>
                )}
    end.

decode_request(Payload) ->
    case trevrpc_wire:decode_request(Payload) of
        {ok, Request} -> {ok, Request};
        error -> invalid(<<"invalid RPC request frame: malformed RpcRequest">>)
    end.

check_method(<<$/, Rest/binary>>) ->
    case binary:split(Rest, <<"/">>) of
        [Service, Method] when Service =/= <<>>, Method =/= <<>> ->
            case binary:match(Method, <<"/">>) of
                nomatch -> ok;
                _ -> malformed_method()
            end;
        _ ->
            malformed_method()
    end;
check_method(_) ->
    malformed_method().

malformed_method() ->
    invalid(<<"malformed RPC method path; expected /<service>/<method>">>).

check_kind({unknown, Value}) ->
    invalid(iolist_to_binary(io_lib:format("unsupported TrevRPC RPC kind ~b", [Value])));
check_kind(_) ->
    ok.

check_stream_compression({unknown, Value}) ->
    invalid(iolist_to_binary(io_lib:format("unsupported TrevRPC stream compression ~b", [Value])));
check_stream_compression(_) ->
    ok.

%% Merges the connection metadata set the REQUEST offers or refers to into
%% its metadata, the call's own entries winning, and returns the ID of an
%% offered set the connection stored, which the call's ANSWER confirms, or
%% 0. The connection process stores the set: this process asks it to before
%% it is admitted, through the same process, so the set is stored before
%% the ANSWER can confirm it. An offer on a connection that keeps no sets
%% serves its own call, and every reference there is unknown.
merge_metadata(#{metadata := Own, connection_metadata := undefined}, _Sets) ->
    {ok, Own, 0};
merge_metadata(#{metadata := Own, connection_metadata := #{id := Id, metadata := Set}}, Sets) when
    map_size(Set) > 0
->
    maybe
        ok ?= validate_metadata(Set),
        Confirmed =
            case Sets of
                none ->
                    0;
                {Router, _Table} ->
                    trevrpc_server_conn:store_connection_metadata(Router, Id, Set),
                    Id
            end,
        {ok, trevrpc_metadata:merge(Set, Own), Confirmed}
    end;
merge_metadata(#{metadata := Own, connection_metadata := #{id := Id}}, Sets) ->
    case trevrpc_server_conn:connection_metadata(Sets, Id) of
        {ok, Set} ->
            {ok, trevrpc_metadata:merge(Set, Own), 0};
        error ->
            invalid(iolist_to_binary(io_lib:format("unknown connection metadata set ~b", [Id])))
    end.

validate_metadata(Metadata) ->
    case trevrpc_metadata:validate(Metadata) of
        ok -> ok;
        {error, Message} -> invalid(Message)
    end.

%% Erlang timers take up to 2^32 - 1 ms; a longer timeout is rejected rather
%% than truncated.
timeout(#{timeout_nanos := 0}) ->
    {ok, infinity};
timeout(#{timeout_nanos := Nanos}) ->
    case (Nanos + 999999) div 1000000 of
        Millis when Millis =< 16#FFFFFFFF -> {ok, Millis};
        _ -> invalid(<<"RPC timeout is too large">>)
    end.

route(Method, Kind, Routes) ->
    case Routes of
        #{Method := #{kind := Kind} = Route} ->
            {ok, Route};
        #{Method := #{kind := Registered}} ->
            invalid(
                iolist_to_binary(
                    io_lib:format("streaming RPC kind mismatch for ~ts: expected ~b, got ~b", [
                        Method, trevrpc_wire:kind_to_int(Registered), trevrpc_wire:kind_to_int(Kind)
                    ])
                )
            );
        #{} ->
            {error,
                trevrpc_status:new(
                    unimplemented,
                    iolist_to_binary(io_lib:format("unknown RPC method ~ts", [Method]))
                )}
    end.

invalid(Message) ->
    {error, invalid_status(Message)}.

invalid_status(Message) ->
    trevrpc_status:new(invalid_argument, Message).

%% Asks the connection to admit the call, then serves it; the connection
%% may refuse it, and then it ends with the lone STATUS of that refusal.
admit(Checked, Stream, Router, Config) ->
    #{request := Request, route := Routed, timeout := Timeout, started := Started} = Checked,
    #{method := Method, kind := Kind} = Request,
    Meta =
        case Config of
            #{telemetry := true, routes := Routes} ->
                trevrpc_telemetry:meta(
                    Method,
                    Kind,
                    is_map_key(Method, Routes),
                    maps:get(peer, Checked),
                    maps:get(transport, Checked)
                );
            #{telemetry := false} ->
                undefined
        end,
    %% A call to a method the server does not have ends once authorized,
    %% without decoding anything.
    {Requests, Offer} =
        case Routed of
            {ok, Found} ->
                {
                    element(1, trevrpc_zstd:directions(maps:get(compression, Found, none))),
                    maps:get(stream_compression, Request)
                };
            {error, _} ->
                {none, none}
        end,
    Admission0 = #{
        flow => maps:get(datagram_flow, Request, 0),
        message_streams => maps:get(message_streams, Request, false),
        kind => Kind,
        offer => Offer,
        fields => maps:get(field_compression, Request) andalso maps:get(field_compression, Config),
        requests => Requests,
        timeout => Timeout,
        telemetry => Meta
    },
    %% A call that streams responses has the connection check them for
    %% its stream idle timeout (see trevrpc_server_conn:idle/3).
    Admission =
        case maps:get(stream_idle_timeout, Config) of
            infinity ->
                Admission0;
            IdleTimeout ->
                case trevrpc_wire:streams_responses(Kind) of
                    true -> Admission0#{idle => IdleTimeout};
                    false -> Admission0
                end
        end,
    Id = trevrpc_stream:id(Stream),
    %% From now on the stream's unread bytes count against the
    %% connection's window too, as its handler may read them slowly.
    ok = trevrpc_transport:track_flow_control(
        trevrpc_stream:transport(Stream), Id, trevrpc_stream:consumed(Stream)
    ),
    case trevrpc_server_conn:admit(Router, Id, trevrpc_stream:ref(Stream), Admission) of
        {ok, #{
            flow := Flow,
            message_streams := MessageStreams,
            stream_requests := Decode,
            activity := Activity
        }} ->
            Deadline = deadline(Timeout),
            %% Built only for a server with hooks, which alone read it.
            Info =
                case Config of
                    #{authorizer := undefined, interceptors := []} -> undefined;
                    #{} -> call_info(Checked, Deadline)
                end,
            case authorize(maps:get(authorizer, Config), Info, Routed) of
                {ok, Route, Context} ->
                    serve(Checked#{
                        route := Route,
                        info => Info,
                        context => Context,
                        stream => Stream,
                        router => Router,
                        deadline => Deadline,
                        config => Config,
                        flow => Flow,
                        message_streams => MessageStreams,
                        stream_requests => Decode,
                        activity => Activity
                    });
                {error, Status} ->
                    Ref = trevrpc_stream:ref(Stream),
                    case trevrpc_server_conn:finish(Router, Id, Ref, {Status, {0, 0}}) of
                        ok -> lone_status(Status, Stream, maps:get(max_frame_size, Config));
                        cancelled -> ok
                    end
            end;
        {refuse, Status} ->
            lone_status(Status, Stream, maps:get(max_frame_size, Config)),
            trevrpc_telemetry:rejected(Started, Meta, Status);
        cancelled ->
            ok
    end.

%% What the authorizer and the interceptors know of the call.
call_info(#{request := #{method := Method, kind := Kind}} = Checked, Deadline) ->
    {Service, Name} = trevrpc_wire:method_names(Method),
    #{
        method => Method,
        service => Service,
        method_name => Name,
        kind => Kind,
        metadata => maps:get(metadata, Checked),
        peer => maps:get(peer, Checked),
        transport => maps:get(transport, Checked),
        early_data => maps:get(early_data, Checked),
        deadline => Deadline
    }.

%% Authorizes the call, then lets its route's lookup fail it: the route and
%% the context the authorizer passed on, or the status that ends the call.
authorize(undefined, _Info, {ok, Route}) ->
    {ok, Route, #{}};
authorize(undefined, _Info, {error, Status}) ->
    {error, Status};
authorize(Authorizer, #{method := Method} = Info, Routed) ->
    Authorized =
        try Authorizer(Info) of
            ok -> {ok, #{}};
            {ok, Context} when is_map(Context) -> {ok, Context};
            {error, #{code := Code} = Status} when Code =/= ok -> {error, Status};
            Other -> invalid_hook(authorizer, Method, Other)
        catch
            Class:Reason:Stack -> failed_hook(authorizer, Method, {Class, Reason, Stack})
        end,
    case {Authorized, Routed} of
        {{ok, Context1}, {ok, Route}} ->
            {ok, Route, Context1};
        {{ok, _}, {error, Status1}} ->
            {error, Status1};
        {{error, Status1}, _} ->
            log_internal(Method, Status1),
            {error, Status1}
    end.

%% Runs the interceptors in order, each with the context the ones before it
%% passed on, and has the connection keep the finish functions they
%% register: the context the handler gets, or the status that ends the call
%% instead.
intercept([], #{context := Context}, _Register) ->
    {ok, Context};
intercept([Interceptor | Rest], #{method := Method} = Info, Register) ->
    Result =
        try Interceptor(Info) of
            ok -> {ok, undefined, #{}};
            {ok, Finish} -> {ok, Finish, #{}};
            {ok, Finish, Context} when is_map(Context) -> {ok, Finish, Context};
            {error, #{code := Code} = Status} when Code =/= ok -> {error, Status};
            Other -> invalid_hook(interceptor, Method, Other)
        catch
            Class:Reason:Stack -> failed_hook(interceptor, Method, {Class, Reason, Stack})
        end,
    case Result of
        {ok, undefined, Added} ->
            intercept(Rest, merge_context(Info, Added), Register);
        {ok, Finish1, Added} when is_function(Finish1, 1) ->
            ok = Register(Finish1),
            intercept(Rest, merge_context(Info, Added), Register);
        {ok, Other1, _} ->
            invalid_hook(interceptor, Method, {ok, Other1});
        {error, Status1} ->
            {error, Status1}
    end.

run_interceptors([], #{context := Context}, _Router, _Id, _Ref) ->
    {ok, Context};
run_interceptors(Interceptors, #{info := Info, context := Context}, Router, Id, Ref) ->
    Method = maps:with([method, service, method_name, kind], Info),
    Register = fun(Finish) -> trevrpc_server_conn:intercepted(Router, Id, Ref, Finish, Method) end,
    intercept(Interceptors, Info#{context => Context}, Register).

merge_context(#{context := Context} = Info, Added) ->
    Info#{context := maps:merge(Context, Added)}.

%% A hook gets the call's metadata, credentials included, so what it
%% returned or raised is reported by its shape, never its terms.
invalid_hook(Hook, Method, Result) ->
    trevrpc_log:log(error, server, invalid_response, #{
        source => Hook, method => Method, returned => trevrpc_log:shape(Result)
    }),
    {error, trevrpc_status:new(internal, <<"internal server error">>)}.

failed_hook(Hook, Method, {Class, Reason, Stack}) ->
    Phase =
        case Hook of
            authorizer -> authorizer_panic;
            interceptor -> interceptor_panic
        end,
    trevrpc_log:log(error, server, Phase, (trevrpc_log:exception(Class, Reason, Stack))#{
        method => Method
    }),
    {error, trevrpc_status:new(internal, <<"internal server error">>)}.

%% Ends a call refused before it ran: its STATUS, and, if the peer has not
%% finished the request side, a stop to it.
lone_status(Status, Stream, Max) ->
    Deadline = erlang:monotonic_time(millisecond) + ?STATUS_TIMEOUT,
    _ = trevrpc_stream:send(Stream, status_frame(Status, Max), true, Deadline),
    _ =
        case trevrpc_stream:peer_finished(Stream) of
            true ->
                ok;
            false ->
                trevrpc_transport:stop_sending(
                    trevrpc_stream:transport(Stream), trevrpc_stream:id(Stream), ?CANCELLED
                )
        end,
    trevrpc_stream:release(Stream).

serve(#{stream := Stream0, router := Router, route := Route, config := Config} = Spec) ->
    Id = trevrpc_stream:id(Stream0),
    Ref = trevrpc_stream:ref(Stream0),
    #{kind := Kind, handler := Handler} = Route,
    #{
        request := #{method := Method} = Request,
        metadata := Metadata,
        deadline := Deadline,
        context := Context
    } = Spec,
    #{
        max_frame_size := MaxFrame,
        max_stream_messages := MaxMessages,
        stream_idle_timeout := IdleTimeout,
        compression := Compression
    } = Config,
    {_, Responses} = trevrpc_zstd:directions(maps:get(compression, Route, none)),
    {Answer, ResponseDict} = trevrpc_zstd:negotiate(
        Compression, Request, maps:get(response_type, Route, undefined), Responses =/= none
    ),
    StreamRequests = maps:get(stream_requests, Spec),
    %% A client that offered stream compression decodes stream-compressed
    %% responses, and one that offered field compression decodes
    %% field-compressed ones; the route decides whether they are.
    StreamResponses =
        maps:get(stream_compression, Request) =/= none andalso Responses =:= stream andalso
            trevrpc_wire:streams_responses(Kind),
    %% Field-compressed responses need room for the first step of the sender's
    %% memory, which the sender reserves as its state grows; a server without
    %% it sends them as it would without field compression.
    FieldResponses =
        maps:get(field_compression, Request) andalso maps:get(field_compression, Config) andalso
            Responses =:= stream andalso trevrpc_wire:streams_responses(Kind) andalso
            trevrpc_zstd_stream:has_room(
                maps:get(stream_budget, Config), trevrpc_zstd_stream:field_step()
            ),
    %% A request that is a single message is bounded by the frame size
    %% alone; a stream of them by the cumulative body limit too.
    Stream1 = trevrpc_stream:charge_messages(trevrpc_wire:streams_requests(Kind), Stream0),
    %% A call with a datagram flow reads the request datagrams of a request
    %% stream, and sends its responses as datagrams if the route lets them;
    %% one whose client asked for message streams sends them on those too,
    %% and reads those of its requests if it accepted them.
    ResponsePriority = response_priority(maps:get(priority, Request), Route),
    ClientPriority = trevrpc_call:priority_cell(maps:get(priority, Request)),
    {Stream, RequestFlow, Sender, MessageSender} = flow(
        maps:get(flow, Spec, undefined),
        #{
            kind => Kind,
            route => Route,
            deadline => Deadline,
            priority => ResponsePriority,
            max_frame_size => MaxFrame,
            client_streams => maps:get(message_streams, Request),
            accepted => maps:get(message_streams, Spec)
        },
        Stream1
    ),
    Call = #call{
        ref = Ref,
        method = Method,
        kind = Kind,
        metadata = Metadata,
        deadline = Deadline,
        owner = self(),
        codec = maps:get(codec, Route, undefined),
        validate = maps:get(Method, maps:get(validators, Config), undefined),
        context = Context,
        peer = maps:get(peer, Spec),
        transport = maps:get(transport, Spec),
        early_data = maps:get(early_data, Spec),
        stats = maps:get(stats, Spec),
        priority = ClientPriority
    },
    trevrpc_call:put_state(Call, #call_state{
        stream = Stream,
        max_frame_size = MaxFrame,
        max_messages = MaxMessages,
        idle_timeout = IdleTimeout,
        activity = maps:get(activity, Spec),
        compression = Compression,
        response_dict = ResponseDict,
        answer = answer_frame(
            Answer,
            StreamRequests,
            maps:get(connection_metadata, Spec),
            maps:get(message_streams, Spec)
        ),
        stream_decoder = request_decoder(StreamRequests, Compression),
        response_sender = response_sender(StreamResponses, FieldResponses, MaxFrame),
        datagram_flow = RequestFlow,
        datagram_sender = Sender,
        reads_streams = maps:get(message_streams, Spec),
        message_sender = MessageSender,
        priority = ClientPriority,
        reserve = fun
            (reserve, Cost) ->
                trevrpc_server_conn:reserve(Router, Id, Ref, Cost);
            (release, Cost) ->
                ok = trevrpc_server_conn:release(Router, Id, Ref, Cost),
                true
        end
    }),
    case run_interceptors(maps:get(interceptors, Config), Spec, Router, Id, Ref) of
        {ok, Intercepted} ->
            Handled = Call#call{context = Intercepted},
            prioritize(Stream, ResponsePriority),
            %% A client streaming requests learns at once which dictionaries
            %% it may compress them with; other calls carry the ANSWER with
            %% their first response frame.
            _ =
                case trevrpc_wire:streams_requests(Kind) of
                    true -> trevrpc_call:send_answer(Handled);
                    false -> ok
                end,
            Result = handle(Kind, Handler, Handled, Config),
            finish(Handled, Kind, Result, Router, Id);
        {error, Status} ->
            %% finish/5 logs an internal status.
            finish(Call, Kind, {error, Status}, Router, Id)
    end.

%% The priority of the response stream: the request's, or else the route's
%% default, or none, which leaves the stream at the transport's default.
response_priority(undefined, #{priority := Default}) -> Default;
response_priority(Priority, _Route) -> Priority.

%% The response stream takes it once the call passed the authorizer and the
%% interceptors and before anything is written to it: a refused call writes
%% only its status, which a priority would not help, and so costs the
%% connection nothing. Without one, the stream stays at the transport's
%% default, which costs no message to the connection either.
prioritize(_Stream, undefined) ->
    ok;
prioritize(Stream, Priority) ->
    trevrpc_transport:set_priority(
        trevrpc_stream:transport(Stream), trevrpc_stream:id(Stream), Priority
    ).

%% What a call with a flow reads and sends apart from its stream. Its
%% request datagrams are read on a request stream, and so are its request
%% message streams when it accepted them (the ANSWER says so). It sends
%% response datagrams if the route makes the responses `unreliable`, and
%% response message streams if the route makes them `droppable` or
%% `unreliable` and the client's REQUEST asked for message streams, on native
%% QUIC and WebTransport, which alone open them here; the datagrams of an
%% unreliable route that do not fit go on them.
flow(undefined, _Call, Stream) ->
    {Stream, undefined, undefined, undefined};
flow({Flow, Credit}, Call, Stream0) ->
    #{kind := Kind, route := Route, accepted := Accepted, max_frame_size := MaxFrame} = Call,
    Delivery = maps:get(delivery, Route, #{}),
    {_, Responses} = trevrpc_datagram:effective(Delivery, Kind),
    {_, Apart} = trevrpc_datagram:unordered(Delivery, Kind),
    MessageSender =
        case
            Apart andalso maps:get(client_streams, Call) andalso
                trevrpc_transport:sends_uni_streams(trevrpc_stream:transport(Stream0))
        of
            true ->
                trevrpc_message_stream_sender:new(Stream0, Flow, #{
                    deadline => maps:get(deadline, Call),
                    priority => maps:get(priority, Call),
                    credit => Credit,
                    enabled => true
                });
            false ->
                undefined
        end,
    Sender =
        case Responses of
            true -> trevrpc_datagram_sender:new(Stream0, Flow, MessageSender);
            false -> undefined
        end,
    {Reading, RequestFlow} =
        case trevrpc_wire:streams_requests(Kind) of
            true ->
                Datagrams = trevrpc_stream:datagrams(Credit, Stream0),
                case Accepted of
                    true -> {trevrpc_stream:message_streams(Credit, MaxFrame, Datagrams), Flow};
                    false -> {Datagrams, Flow}
                end;
            false ->
                {Stream0, undefined}
        end,
    {Reading, RequestFlow, Sender, MessageSender}.

%% The receiver of the request stream, if the call decodes stream-compressed
%% or field-compressed requests.
request_decoder(#{zstd := false, fields := false}, _Compression) ->
    undefined;
request_decoder(#{zstd := true, fields := false}, Compression) ->
    trevrpc_zstd_stream:decoder(Compression, all);
request_decoder(#{zstd := true, fields := true}, Compression) ->
    trevrpc_zstd_stream:with_fields(trevrpc_zstd_stream:decoder(Compression, all));
request_decoder(#{zstd := false, fields := true}, _Compression) ->
    trevrpc_zstd_stream:field_decoder().

%% The sender of the response stream, if the client decodes stream-compressed
%% or field-compressed responses and the route compresses them: it
%% field-compresses them as soon as the call starts, since the client's
%% REQUEST enabled them.
response_sender(false, false, _MaxFrame) ->
    undefined;
response_sender(Zstd, false, _MaxFrame) ->
    trevrpc_zstd_stream:sender(Zstd);
response_sender(Zstd, true, MaxFrame) ->
    trevrpc_zstd_stream:with_fields(trevrpc_zstd_stream:sender(Zstd), MaxFrame, true).

%% The ANSWER the call owes: to a dictionary query, that it decodes
%% stream-compressed and field-compressed requests, that the connection stored
%% the connection metadata set the REQUEST offered, and that it accepts
%% request message streams.
answer_frame(undefined, #{zstd := false, fields := false}, 0, false) ->
    [];
answer_frame(Dictionaries, #{zstd := Zstd, fields := Fields}, Confirmed, MessageStreams) ->
    Answer = #{
        dictionaries =>
            case Dictionaries of
                undefined -> [];
                _ -> Dictionaries
            end,
        stream_compression => Zstd,
        field_compression => Fields,
        connection_metadata => Confirmed,
        message_streams => MessageStreams
    },
    trevrpc_frame:encode(answer, trevrpc_wire:encode_answer(Answer)).

handle(Kind, Handler, Call, Config) when Kind =:= unary; Kind =:= server_streaming ->
    maybe
        {ok, Message} ?= read_request(Call, Kind, maps:get(initial_request_timeout, Config)),
        {ok, Request} ?= trevrpc_call:decode(Call, Message, <<"failed to decode request">>),
        invoke(Call, fun() -> encoded(Call, Handler(Request, Call)) end)
    end;
handle(_Kind, Handler, Call, _Config) ->
    invoke(Call, fun() -> encoded(Call, Handler(Call)) end).

%% A single response, encoded with the route's codec. One it cannot encode
%% ends the call with an `internal` status, which the client sees as an
%% internal server error, as for a crashing handler.
encoded(#call{kind = Kind, codec = Codec}, {ok, Response}) when
    Kind =:= unary; Kind =:= client_streaming
->
    case trevrpc_codec:encode(Codec, Response) of
        {ok, Message} -> {ok, Message};
        error -> {error, trevrpc_status:new(internal, <<"failed to encode response">>)}
    end;
encoded(_Call, Result) ->
    Result.

%% The stream idle timeout of a response stream counts from when the
%% handler starts.
invoke(Call, Fun) ->
    trevrpc_call:waiting(trevrpc_call:state(Call)),
    try
        Fun()
    catch
        Class:Reason:Stack ->
            trevrpc_log:log(error, server, handler_panic, (trevrpc_log:exception(
                Class, Reason, Stack
            ))#{
                method => trevrpc_call:method(Call)
            }),
            {error, trevrpc_status:new(internal, <<"internal server error">>)}
    end.

%% Reads the single request message of a unary or server-streaming call,
%% and what follows it. A unary call reads the end of the request stream,
%% which must follow the message within the initial request timeout, before
%% it runs. A server-streaming call reads its message within that timeout,
%% and runs at once, whether or not the end came: its client may hold the
%% end back to send priority updates, which a reader of its own takes while
%% the handler runs (see trevrpc_request_reader). PRIORITY_UPDATE frames read
%% here are applied as they are read (see trevrpc_call:read/2).
read_request(Call, Kind, InitialTimeout) ->
    State = trevrpc_call:state(Call),
    Deadline = trevrpc_call:deadline(Call),
    First =
        case Kind of
            unary -> Deadline;
            server_streaming -> earliest(Deadline, InitialTimeout)
        end,
    case trevrpc_call:read(State, First) of
        {{ok, {message, Request}}, Next} ->
            Read = Next#call_state{request_bytes = byte_size(Request)},
            Until =
                case Kind of
                    unary -> earliest(Deadline, InitialTimeout);
                    server_streaming -> erlang:monotonic_time(millisecond)
                end,
            case request_end(Call, Kind, Read, Until) of
                ok -> {ok, Request};
                Error -> Error
            end;
        {eof, Next} ->
            trevrpc_call:put_state(Call, Next#call_state{request_end = eof}),
            {error,
                trevrpc_status:new(
                    invalid_argument, <<"request stream ended before the request message">>
                )};
        {{error, {unexpected, Type}}, Next} ->
            request_error(
                Call,
                Next,
                iolist_to_binary(
                    io_lib:format("request stream carried ~s where the request message belongs", [
                        trevrpc_frame:name(Type)
                    ])
                )
            );
        {{error, timeout}, Next} ->
            trevrpc_call:put_state(Call, Next),
            {error,
                trevrpc_status:new(deadline_exceeded, <<"initial request completion timeout">>)};
        {{error, Reason}, Next} ->
            trevrpc_call:put_state(Call, Next),
            {error, trevrpc_call:read_status(Reason, Next)}
    end.

%% Reads what follows the request message until `Until`: the end of the
%% stream, which a server-streaming call that has not read it yet leaves to
%% its request reader.
request_end(Call, Kind, State, Until) ->
    case trevrpc_call:read(State, Until) of
        {eof, Ended} ->
            trevrpc_call:put_state(Call, Ended#call_state{request_end = eof});
        {{ok, {message, _}}, Ended} ->
            request_error(
                Call, Ended, <<"request stream carried MESSAGE after the request message">>
            );
        {{error, timeout}, Ended} when Kind =:= server_streaming ->
            trevrpc_call:put_state(Call, trevrpc_request_reader:start(Ended));
        {{error, timeout}, Ended} ->
            trevrpc_call:put_state(Call, Ended),
            {error,
                trevrpc_status:new(deadline_exceeded, <<"initial request completion timeout">>)};
        {{error, Reason}, Ended} ->
            trevrpc_call:put_state(Call, Ended),
            {error, trevrpc_call:read_status(Reason, Ended)}
    end.

request_error(Call, State, Message) ->
    trevrpc_call:put_state(Call, State),
    {error, trevrpc_status:new(invalid_argument, Message)}.

earliest(infinity, infinity) -> infinity;
earliest(Deadline, infinity) -> Deadline;
earliest(Deadline, Timeout) -> min(Deadline, erlang:monotonic_time(millisecond) + Timeout).

%% Writes the call's end: its single response message, if it has one, and
%% its terminal STATUS, once the connection released its slots. The
%% connection, which emitted the call's telemetry start when it admitted
%% it, alone emits its stop and runs its finish functions, with the status
%% and message sizes given here once this process exits, or with whatever
%% stopped it first, so that each is reported once.
finish(Call, Kind, Result, Router, Id) ->
    State = trevrpc_call:state(Call),
    %% The handler returned, so its response stream is no longer idle.
    trevrpc_call:busy(State),
    #call_state{trailers = Trailers, max_frame_size = Max, answer = Answer} = State,
    %% A call that sent response datagrams announces them before its STATUS,
    %% and one that ended message streams, after, once they all ended.
    Until = earliest(Call#call.deadline, ?STATUS_TIMEOUT),
    %% The datagram sender goes first: it hands the frames of a datagram that
    %% failed to the message stream sender.
    DatagramCount = trevrpc_datagram_sender:finish(Until, State#call_state.datagram_sender),
    StreamCount = trevrpc_message_stream_sender:finish(Until, State#call_state.message_sender),
    Count = [DatagramCount | StreamCount],
    {Frames, Ended, ResponseBytes} =
        case response(Call#call.method, Kind, Result, Max) of
            {ok, Message, Size} ->
                {
                    [
                        Answer,
                        element(1, trevrpc_call:encode_message(State, Message)),
                        status_frame(#{metadata => Trailers}, Max)
                    ],
                    trevrpc_status:ok(),
                    Size
                };
            ok ->
                {
                    [Answer, Count | status_frame(#{metadata => Trailers}, Max)],
                    trevrpc_status:ok(),
                    0
                };
            {error, Status} ->
                log_internal(Call#call.method, Status),
                {
                    [
                        Answer,
                        Count
                        | status_frame(maps:merge(#{metadata => Trailers}, Status), Max)
                    ],
                    Status,
                    0
                }
        end,
    Bytes = {State#call_state.request_bytes, ResponseBytes},
    case trevrpc_server_conn:finish(Router, Id, Call#call.ref, {Ended, Bytes}) of
        ok ->
            Deadline = erlang:monotonic_time(millisecond) + ?STATUS_TIMEOUT,
            Stream = State#call_state.stream,
            _ =
                case trevrpc_stream:send(Stream, Frames, true, Deadline) of
                    {ok, _} -> ok;
                    _Failed -> trevrpc_server_conn:unsent(Router, Id, Call#call.ref)
                end,
            %% Release a client still uploading, even before it reads the
            %% status, or a server-streaming client that held back the end of
            %% its requests, for which that ends its priority updates.
            RequestEnd =
                case State#call_state.request_reader of
                    undefined -> State#call_state.request_end;
                    Reader -> trevrpc_request_reader:stop(Reader)
                end,
            _ =
                case RequestEnd of
                    eof ->
                        ok;
                    _ ->
                        trevrpc_transport:stop_sending(
                            trevrpc_stream:transport(Stream), Id, ?CANCELLED
                        )
                end,
            %% Requests routed here that the handler never read give their
            %% credit back. The connection routed them before it took the
            %% finish request, so they are all in the mailbox now, and it
            %% returns the credit of whatever arrives later itself.
            trevrpc_stream:release(Stream);
        cancelled ->
            ok
    end.

%% A handler's result, checked against what the method's kind responds with.
response(_Method, Kind, {ok, Message}, Max) when Kind =:= unary; Kind =:= client_streaming ->
    case iolist_size(Message) of
        Size when Size > Max ->
            {error,
                trevrpc_status:new(
                    resource_exhausted,
                    iolist_to_binary(
                        io_lib:format("frame length ~b exceeds maximum ~b", [Size, Max])
                    )
                )};
        Size ->
            {ok, Message, Size}
    end;
response(_Method, Kind, ok, _Max) when
    Kind =:= server_streaming; Kind =:= bidirectional_streaming
->
    ok;
response(_Method, _Kind, {error, #{code := Code} = Status}, _Max) when Code =/= ok ->
    {error, Status};
response(Method, _Kind, Other, _Max) ->
    trevrpc_log:log(error, server, invalid_response, #{
        source => handler, method => Method, returned => trevrpc_log:shape(Other)
    }),
    {error, trevrpc_status:new(internal, <<"internal server error">>)}.

log_internal(Method, #{code := internal} = Status) ->
    case trevrpc_status:message(Status) of
        <<"internal server error">> ->
            ok;
        Message ->
            trevrpc_log:log(error, server, internal_error, #{method => Method, message => Message})
    end;
log_internal(_Method, _Status) ->
    ok.

-doc """
The STATUS frame of a call's end. An `internal` status reaches the
client as "internal server error", without details, so a handler's own
message does not leak. A status too large for a frame goes without its
details, then without its trailing metadata and with its message cut to
fit, so the call still ends with its code.
""".
-spec status_frame(trevrpc_status:status(), pos_integer()) -> iodata().
status_frame(#{code := internal} = Status, Max) ->
    fit(Status#{message => <<"internal server error">>, details => []}, Max);
status_frame(Status, Max) ->
    fit(Status, Max).

fit(Status, Max) ->
    Payload = iolist_to_binary(trevrpc_wire:encode_status(Status)),
    if
        byte_size(Payload) =< Max ->
            trevrpc_frame:encode(status, Payload);
        is_map_key(details, Status) ->
            fit(maps:remove(details, Status), Max);
        is_map_key(metadata, Status) ->
            fit(maps:remove(metadata, Status), Max);
        true ->
            Message = trevrpc_status:message(Status),
            Cut = truncate(Message, byte_size(Message) - (byte_size(Payload) - Max)),
            trevrpc_frame:encode(status, trevrpc_wire:encode_status(Status#{message => Cut}))
    end.

%% The longest prefix of a UTF-8 string within Size bytes, cut between
%% characters.
truncate(_Message, Size) when Size =< 0 ->
    <<>>;
truncate(Message, Size) ->
    <<Prefix:Size/binary, _/binary>> = Message,
    case unicode:characters_to_binary(Prefix) of
        Prefix -> Prefix;
        _ -> truncate(Message, Size - 1)
    end.
