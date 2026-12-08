%% The generator end to end: protoc parses the protos in test/proto, the
%% generator answers the request built from them, and the modules it
%% generates are compiled with warnings as errors and loaded.
%%
%% protoc must be on the PATH. TREVRPC_PROTO names the directory of
%% trevrpc/options.proto, the repository's proto/ by default.
-module(protoc_gen_trevrpc_erlang_tests).

-include_lib("eunit/include/eunit.hrl").

-define(METHODS, example_methods_v1_methods).
-define(REQUEST, 'example.methods.v1.Request').
-define(REPLY, 'example.methods.v1.Reply').
-define(PATH(Method), <<"/example.methods.v1.Methods/", Method>>).

%%% Generated code

maps_test_() ->
    {setup, fun() -> load(generated(["methods.proto"], <<>>)) end, fun(Files) ->
        [
            ?_assertEqual([<<"example_methods_v1_methods.erl">>, <<"methods_pb.erl">>], Files),
            {"messages", fun messages/0},
            {"message module holds what its file uses", fun message_closure/0},
            {"routes from handler funs", fun routes_from_funs/0},
            {"routes from a module", fun routes_from_module/0},
            {"compression", fun compression/0},
            {"priority", fun priority/0},
            {"route codecs", fun route_codecs/0},
            {"client functions", fun client_functions/0},
            {"behaviour", fun behaviour/0}
        ]
    end}.

messages() ->
    Request = #{
        text => <<"hé"/utf8>>,
        count => 3,
        at => #{seconds => 1, nanos => 2},
        kind => 'KIND_ONE',
        nested => #{data => <<1, 2>>},
        by_name => #{<<"k">> => #{data => <<3>>}},
        choice => {name, <<"n">>}
    },
    Bin = methods_pb:encode_msg(Request, ?REQUEST),
    ?assertEqual(Request, methods_pb:decode_msg(Bin, ?REQUEST)),
    %% Strings are binaries, and an unset optional field is left out.
    ?assertEqual(
        #{text => <<>>, kind => 'KIND_UNSPECIFIED', by_name => #{}},
        methods_pb:decode_msg(
            <<>>, ?REQUEST
        )
    ).

%% The file's own messages and the types they use, Timestamp among them,
%% but not descriptor.proto, which trevrpc/options.proto extends.
message_closure() ->
    Names = methods_pb:get_msg_names(),
    ?assert(lists:member('example.methods.v1.Unused', Names)),
    ?assert(lists:member('google.protobuf.Timestamp', Names)),
    ?assertNot(lists:member('google.protobuf.MethodOptions', Names)),
    ?assertNot(lists:member('trevrpc.MethodOptions', Names)),
    ?assertEqual(["methods", "timestamp"], lists:sort(methods_pb:get_all_proto_names())).

routes_from_funs() ->
    Unary = fun(_Request, _Call) -> {ok, #{}} end,
    Bidi = fun(_Call) -> ok end,
    Routes = ?METHODS:routes(#{unary => Unary, bidi => Bidi}),
    ?assertEqual([?PATH("Bidi"), ?PATH("Unary")], lists:sort(maps:keys(Routes))),
    ?assertMatch(
        #{
            kind := unary,
            handler := Unary,
            request_type := <<"example.methods.v1.Request">>,
            response_type := <<"example.methods.v1.Reply">>,
            codec := #{}
        },
        maps:get(?PATH("Unary"), Routes)
    ),
    ?assertNot(is_map_key(compression, maps:get(?PATH("Unary"), Routes))),
    ?assertMatch(
        #{kind := bidirectional_streaming, handler := Bidi}, maps:get(?PATH("Bidi"), Routes)
    ),
    ?assertError(
        {unknown_method, nope, [
            background,
            bidi,
            client_stream,
            compressed,
            droppable,
            future_delivery,
            get_http_status,
            incremental,
            'receive',
            redacted,
            server_stream,
            stream_compressed,
            unary,
            unreliable
        ]},
        ?METHODS:routes(#{unary => Unary, nope => Bidi})
    ).

routes_from_module() ->
    Routes = ?METHODS:routes(handler_module),
    ?assertEqual(14, map_size(Routes)),
    Arity = fun(Path) ->
        #{handler := Handler} = maps:get(Path, Routes),
        {module, handler_module} = erlang:fun_info(Handler, module),
        element(2, erlang:fun_info(Handler, arity))
    end,
    ?assertEqual(2, Arity(?PATH("Unary"))),
    ?assertEqual(1, Arity(?PATH("ClientStream"))),
    ?assertEqual(2, Arity(?PATH("ServerStream"))),
    ?assertEqual(1, Arity(?PATH("Bidi"))),
    ?assertMatch(#{kind := unary}, maps:get(?PATH("Receive"), Routes)),
    ?assertMatch(#{kind := unary}, maps:get(?PATH("GetHTTPStatus"), Routes)).

%% As the Go generator has it: no direction with a redacted field, and a
%% context per call only where a direction streams. The delivery options
%% are a route's and a call's `delivery`, left out where both directions are
%% reliable.
compression() ->
    Routes = ?METHODS:routes(handler_module),
    Compression = fun(Method) ->
        Path = <<"/example.methods.v1.Methods/", (list_to_binary(Method))/binary>>,
        maps:get(compression, maps:get(Path, Routes), none)
    end,
    ?assertEqual(message, Compression("Compressed")),
    ?assertEqual(#{requests => stream, responses => message}, Compression("StreamCompressed")),
    ?assertEqual(#{requests => none, responses => stream}, Compression("Redacted")),
    ?assertEqual(none, Compression("Unreliable")),
    ?assertEqual(none, Compression("Unary")),
    ?assertMatch(
        #{delivery := #{requests := unreliable, responses := unreliable}},
        maps:get(?PATH("Unreliable"), Routes)
    ),
    ?assertNot(is_map_key(delivery, maps:get(?PATH("Bidi"), Routes))),
    ?assertEqual(
        #{requests => droppable},
        maps:get(delivery, maps:get(?PATH("Droppable"), Routes))
    ),
    ?assertNot(is_map_key(delivery, maps:get(?PATH("FutureDelivery"), Routes))),
    ?assertMatch(
        {bidi, channel, _, #{delivery := #{requests := unreliable, responses := unreliable}}},
        ?METHODS:unreliable(channel)
    ),
    ?assertMatch(
        {bidi, channel, _, #{delivery := #{requests := droppable}}},
        ?METHODS:droppable(channel)
    ),
    {bidi, channel, _, Future} = ?METHODS:future_delivery(channel),
    ?assertNot(is_map_key(delivery, Future)).

%% A method's priority is its routes' and calls' `priority`, its urgency 3
%% when it sets none.
priority() ->
    Routes = ?METHODS:routes(handler_module),
    ?assertMatch(
        #{priority := #{urgency := 6, incremental := false}}, maps:get(?PATH("Background"), Routes)
    ),
    ?assertMatch(
        #{priority := #{urgency := 3, incremental := true}}, maps:get(?PATH("Incremental"), Routes)
    ),
    ?assertNot(is_map_key(priority, maps:get(?PATH("Unary"), Routes))),
    ?assertMatch(
        {client_stream, channel, _, #{priority := #{urgency := 6, incremental := false}}},
        ?METHODS:background(channel)
    ),
    ?assertMatch(
        {unary, channel, _, #{}, #{priority := #{urgency := 3, incremental := true}}},
        ?METHODS:incremental(channel, #{})
    ).

%% A route decodes requests and encodes replies.
route_codecs() ->
    #{codec := #{encode := Encode, decode := Decode}} =
        maps:get(?PATH("Unary"), ?METHODS:routes(handler_module)),
    Request = methods_pb:encode_msg(#{text => <<"in">>}, ?REQUEST),
    ?assertMatch(#{text := <<"in">>}, Decode(Request)),
    ?assertEqual(
        #{text => <<"out">>},
        methods_pb:decode_msg(iolist_to_binary(Encode(#{text => <<"out">>})), ?REPLY)
    ),
    ?assertError(_, Decode(<<255>>)).

%% A call encodes requests and decodes replies, and its own options win
%% over the schema's.
client_functions() ->
    Request = #{text => <<"in">>},
    {unary, channel, Path, Request, Options} = ?METHODS:unary(channel, Request),
    ?assertEqual(?PATH("Unary"), Path),
    #{codec := #{encode := Encode, decode := Decode}} = Options,
    ?assertEqual(
        #{text => <<"in">>},
        maps:with([text], methods_pb:decode_msg(iolist_to_binary(Encode(Request)), ?REQUEST))
    ),
    ?assertEqual(#{text => <<"out">>}, Decode(methods_pb:encode_msg(#{text => <<"out">>}, ?REPLY))),
    ?assertMatch(
        #{
            request_type := <<"example.methods.v1.Request">>,
            response_type := <<"example.methods.v1.Reply">>
        },
        Options
    ),
    {unary, channel, _, _, Overridden} =
        ?METHODS:compressed(channel, Request, #{timeout => 5, compression => none}),
    ?assertMatch(#{timeout := 5, compression := none, codec := #{}}, Overridden),
    ?assertMatch(
        {unary, channel, _, _, #{compression := message}}, ?METHODS:compressed(channel, Request)
    ),
    ?assertMatch(
        {server_stream, channel, <<"/example.methods.v1.Methods/ServerStream">>, Request, #{}},
        ?METHODS:server_stream(channel, Request)
    ),
    ?assertMatch(
        {client_stream, channel, <<"/example.methods.v1.Methods/ClientStream">>, #{timeout := 1}},
        ?METHODS:client_stream(channel, #{timeout => 1})
    ),
    ?assertMatch(
        {bidi, channel, <<"/example.methods.v1.Methods/Bidi">>, #{codec := #{}}},
        ?METHODS:bidi(channel)
    ),
    ?assertMatch(
        {unary, channel, <<"/example.methods.v1.Methods/Receive">>, _, _},
        ?METHODS:'receive'(channel, Request)
    ),
    ?assertMatch(
        {unary, channel, <<"/example.methods.v1.Methods/GetHTTPStatus">>, _, _},
        ?METHODS:get_http_status(channel, Request)
    ).

behaviour() ->
    ?assertEqual(
        lists:sort([
            {unary, 2},
            {client_stream, 1},
            {server_stream, 2},
            {bidi, 1},
            {compressed, 2},
            {stream_compressed, 1},
            {redacted, 1},
            {unreliable, 1},
            {droppable, 1},
            {future_delivery, 1},
            {background, 1},
            {incremental, 2},
            {'receive', 2},
            {get_http_status, 2}
        ]),
        lists:sort(?METHODS:behaviour_info(callbacks))
    ).

records_test_() ->
    trevrpc_gen_test:generating(fun records/0).

records() ->
    Files = load(generated(["methods.proto"], <<"msg_format=records">>)),
    ?assertEqual(
        [<<"example_methods_v1_methods.erl">>, <<"methods_pb.erl">>, <<"methods_pb.hrl">>], Files
    ),
    Bin = methods_pb:encode_msg({?REPLY, <<"text">>}, ?REPLY),
    ?assertEqual({?REPLY, <<"text">>}, methods_pb:decode_msg(Bin, ?REPLY)).

%% A service without methods, in a file without a package.
empty_test_() ->
    trevrpc_gen_test:generating(fun empty/0).

empty() ->
    ?assertEqual([<<"empty.erl">>, <<"empty_pb.erl">>], load(generated(["empty.proto"], <<>>))),
    ?assertEqual(#{}, empty:routes(handler_module)),
    ?assertEqual(#{}, empty:routes(#{})),
    ?assertError({unknown_method, nope, []}, empty:routes(#{nope => fun(_) -> ok end})),
    ?assertEqual(
        #{value => 7}, empty_pb:decode_msg(empty_pb:encode_msg(#{value => 7}, 'Lonely'), 'Lonely')
    ).

module_names_test_() ->
    trevrpc_gen_test:generating(fun module_names/0).

module_names() ->
    {ok, Files} = generate(
        ["methods.proto"], <<"module_prefix=my_,pb_suffix=_proto,service_suffix=_svc">>
    ),
    ?assertEqual(
        [<<"my_example_methods_v1_methods_svc.erl">>, <<"my_methods_proto.erl">>],
        lists:sort([Name || {Name, _} <- Files])
    ),
    {_, Service} = lists:keyfind(<<"my_example_methods_v1_methods_svc.erl">>, 1, Files),
    ?assertMatch({match, _}, re:run(Service, <<"my_methods_proto:decode_msg">>)).

%% A file in a subdirectory, alone with its base name, which is all of its
%% gpb key.
subdirectory_test_() ->
    trevrpc_gen_test:generating(fun subdirectory/0).

subdirectory() ->
    {ok, Files} = generate(["nested/v1/point.proto"], <<>>),
    ?assertEqual([<<"point_pb.erl">>], [Name || {Name, _} <- Files]).

%% Files gpb can only tell apart by their directories: a file with the base
%% name of trevrpc/options.proto, which it imports, and one that imports a
%% file of its base name, whose message its module holds.
file_names_test_() ->
    trevrpc_gen_test:generating(fun file_names/0).

file_names() ->
    {ok, Options} = generate(["options.proto"], <<>>),
    ?assertEqual(
        [<<"example_files_v1_files.erl">>, <<"options_pb.erl">>],
        lists:sort([Name || {Name, _} <- Options])
    ),
    {ok, Thing} = generate(["files/app/thing.proto"], <<>>),
    ?assertEqual([<<"thing_pb.erl">>], [Name || {Name, _} <- Thing]),
    {_, Module} = lists:keyfind(<<"thing_pb.erl">>, 1, Thing),
    ?assertMatch({match, _}, re:run(Module, <<"'example.files.lib.Item'">>)).

%% The clauses of the introspection functions gpb writes from maps keyed by
%% atoms, sorted, the clause for anything else kept last, and the rest of
%% the module, a function with that clause alone included, as it was.
sorted_clauses_test() ->
    Source = <<
        "-module(m_pb).\n"
        "get_proto_by_msg_name_as_fqbin(<<\"b\">>) -> \"m\";\n"
        "get_proto_by_msg_name_as_fqbin(<<\"c\">>) ->\n"
        "    \"m\";\n"
        "get_proto_by_msg_name_as_fqbin(<<\"a\">>) -> \"m\";\n"
        "get_proto_by_msg_name_as_fqbin(E) -> error({gpb_error, {badmsg, E}}).\n"
        "\n"
        "-spec get_proto_by_enum_name_as_fqbin(_) -> no_return().\n"
        "get_proto_by_enum_name_as_fqbin(E) -> error({gpb_error, {badenum, E}}).  \n"
        "other(<<\"b\">>) -> 1;\n"
        "other(<<\"a\">>) -> 2.\n"
    >>,
    ?assertEqual(
        {ok, <<
            "-module(m_pb).\n"
            "get_proto_by_msg_name_as_fqbin(<<\"a\">>) -> \"m\";\n"
            "get_proto_by_msg_name_as_fqbin(<<\"b\">>) -> \"m\";\n"
            "get_proto_by_msg_name_as_fqbin(<<\"c\">>) ->\n"
            "    \"m\";\n"
            "get_proto_by_msg_name_as_fqbin(E) -> error({gpb_error, {badmsg, E}}).\n"
            "\n"
            "-spec get_proto_by_enum_name_as_fqbin(_) -> no_return().\n"
            "get_proto_by_enum_name_as_fqbin(E) -> error({gpb_error, {badenum, E}}).  \n"
            "other(<<\"b\">>) -> 1;\n"
            "other(<<\"a\">>) -> 2.\n"
        >>},
        trevrpc_gen_messages:sorted_clauses(Source)
    ),
    %% gpb's output as the sorting doesn't expect it is an error: a function
    %% that doesn't end, or one whose last clause isn't for anything else.
    Error = {error, <<"cannot sort the clauses of gpb's get_proto_by_msg_name_as_fqbin/1">>},
    ?assertEqual(
        Error,
        trevrpc_gen_messages:sorted_clauses(
            <<"get_proto_by_msg_name_as_fqbin(<<\"b\">>) -> \"m\";\n">>
        )
    ),
    ?assertEqual(
        Error,
        trevrpc_gen_messages:sorted_clauses(
            <<
                "get_proto_by_msg_name_as_fqbin(<<\"b\">>) -> \"m\";\n"
                "get_proto_by_msg_name_as_fqbin(<<\"a\">>) -> \"m\".\n"
            >>
        )
    ).

%% Only the modules of records Gleam names are sorted: not their headers,
%% nor modules of other formats.
in_order_test() ->
    Unsorted = <<
        "get_proto_by_msg_name_as_fqbin(<<\"b\">>) -> \"m\";\n"
        "get_proto_by_msg_name_as_fqbin(<<\"a\">>) -> \"m\";\n"
        "get_proto_by_msg_name_as_fqbin(E) -> error({gpb_error, {badmsg, E}}).\n"
    >>,
    Sorted = <<
        "get_proto_by_msg_name_as_fqbin(<<\"a\">>) -> \"m\";\n"
        "get_proto_by_msg_name_as_fqbin(<<\"b\">>) -> \"m\";\n"
        "get_proto_by_msg_name_as_fqbin(E) -> error({gpb_error, {badmsg, E}}).\n"
    >>,
    ?assertEqual(
        {ok, Sorted}, trevrpc_gen_messages:in_order({records, #{}}, <<"m_pb.erl">>, Unsorted)
    ),
    ?assertEqual(
        {ok, Unsorted}, trevrpc_gen_messages:in_order({records, #{}}, <<"m_pb.hrl">>, Unsorted)
    ),
    ?assertEqual({ok, Unsorted}, trevrpc_gen_messages:in_order(maps, <<"m_pb.erl">>, Unsorted)),
    ?assertEqual({ok, Unsorted}, trevrpc_gen_messages:in_order(records, <<"m_pb.erl">>, Unsorted)).

%% gpb's keys, checked against the paths they key: a key that isn't the end
%% of its file's path, or a key too few, is an error.
keyed_test() ->
    Paths = [<<"options.proto">>, <<"trevrpc/options.proto">>, <<"x.protodevel">>],
    ?assertEqual(
        {ok, #{
            <<"options.proto">> => "./options",
            <<"trevrpc/options.proto">> => "trevrpc/options",
            <<"x.protodevel">> => "x.protodevel"
        }},
        trevrpc_gen_messages:keyed(Paths, ["./options", "trevrpc/options", "x.protodevel"])
    ),
    Error = {error, <<"gpb's keys of the proto files are not the ends of their paths">>},
    ?assertEqual(Error, trevrpc_gen_messages:keyed(Paths, ["trevrpc/options", "./options", "x"])),
    ?assertEqual(Error, trevrpc_gen_messages:keyed(Paths, ["./options", "trevrpc/options"])),
    ?assertEqual(Error, trevrpc_gen_messages:keyed([<<"a/thing.proto">>], ["b/thing"])).

%% A service whose file imports buf/validate/validate.proto, here through
%% another file, gets descriptor_set/0: the descriptors of its file and
%% every file it imports, imports first, without source code info.
descriptor_set_test_() ->
    trevrpc_gen_test:generating(fun descriptor_set/0).

descriptor_set() ->
    ?assertEqual(
        [<<"example_validated_v1_validated.erl">>, <<"service_pb.erl">>],
        load(generated(["validated/v1/service.proto"], <<>>))
    ),
    Set = example_validated_v1_validated:descriptor_set(),
    Files = [trevrpc_gen_test:fields(File) || {1, {bytes, File}} <- trevrpc_gen_test:fields(Set)],
    Names = [Name || Fields <- Files, {1, {bytes, Name}} <- Fields],
    ?assertEqual(
        [<<"buf/validate/validate.proto">>, <<"validated/v1/rules.proto">>],
        [Name || Name <- Names, not is_google(Name)] -- [<<"validated/v1/service.proto">>]
    ),
    ?assertEqual(<<"validated/v1/service.proto">>, lists:last(Names)),
    %% Each file comes after the files it imports.
    lists:foldl(
        fun(Fields, Seen) ->
            [?assert(lists:member(Import, Seen)) || {3, {bytes, Import}} <- Fields],
            [Name || {1, {bytes, Name}} <- Fields] ++ Seen
        end,
        [],
        Files
    ),
    ?assertEqual([], [Info || Fields <- Files, {9, _} = Info <- Fields]),
    %% rules.proto's field keeps its buf.validate option, extension 1159 of
    %% FieldOptions.
    {_, RulesFile} = lists:keyfind([{1, {bytes, <<"validated/v1/rules.proto">>}}], 1, [
        {[F || {1, _} = F <- Fields], Fields}
     || Fields <- Files
    ]),
    [Name] = [trevrpc_gen_test:fields(M) || {4, {bytes, M}} <- RulesFile],
    [Field] = [trevrpc_gen_test:fields(F) || {2, {bytes, F}} <- Name],
    [FieldOptions] = [trevrpc_gen_test:fields(O) || {8, {bytes, O}} <- Field],
    ?assertMatch([{1159, {bytes, _}}], FieldOptions).

is_google(<<"google/protobuf/", _/binary>>) -> true;
is_google(_Name) -> false.

%% Services whose file does not import buf/validate/validate.proto have
%% no descriptor_set/0.
no_descriptor_set_test_() ->
    trevrpc_gen_test:generating(fun no_descriptor_set/0).

no_descriptor_set() ->
    load(generated(["methods.proto"], <<>>)),
    ?assertNot(erlang:function_exported(?METHODS, descriptor_set, 0)).

%%% Messages only

%% messages_only writes gpb's files alone, as they are without it: the
%% trevrpc code generator writes the service modules itself.
messages_only_test_() ->
    trevrpc_gen_test:generating(fun messages_only/0).

messages_only() ->
    {ok, Whole} = generate(["methods.proto"], <<"msg_format=records">>),
    Messages = [File || {Name, _} = File <- Whole, Name =/= <<"example_methods_v1_methods.erl">>],
    ?assertEqual([<<"methods_pb.erl">>, <<"methods_pb.hrl">>], [Name || {Name, _} <- Messages]),
    ?assertEqual(
        {ok, Messages}, generate(["methods.proto"], <<"msg_format=records,messages_only">>)
    ),
    ?assertEqual(
        {ok, Messages}, generate(["methods.proto"], <<"messages_only=true,msg_format=records">>)
    ),
    ?assertEqual(
        {ok, Whole},
        generate(["methods.proto"], <<"messages_only,messages_only=false,msg_format=records">>)
    ),
    ?assertEqual(
        [<<"methods_pb.erl">>],
        load(generated(["methods.proto"], <<"messages_only">>))
    ).

%% messages_only runs every check the whole plugin does, so that an error
%% reads the same from either half of the code generator's Erlang.
messages_only_errors_test_() ->
    trevrpc_gen_test:generating([
        ?_assertEqual(
            generate(["errors/collision.proto"], <<>>),
            generate(["errors/collision.proto"], <<"messages_only">>)
        ),
        ?_assertEqual(
            generate(["errors/stream_unary.proto"], <<>>),
            generate(["errors/stream_unary.proto"], <<"messages_only">>)
        ),
        ?_assertEqual(
            {error, <<"service Empty and the messages of empty.proto both require module empty">>},
            generate(["empty.proto"], <<"messages_only,pb_suffix=">>)
        ),
        ?_assertEqual(
            {error, <<"invalid messages_only \"yes\": expected true or false">>},
            generate(["empty.proto"], <<"messages_only=yes">>)
        )
    ]).

%%% Failures

errors_test_() ->
    trevrpc_gen_test:generating([
        ?_assertEqual(
            {error, <<
                "service example.errors.Collision RPC methods GetFoo and Get_Foo both require "
                "generated function get_foo"
            >>},
            generate(["errors/collision.proto"], <<>>)
        ),
        ?_assertEqual(
            {error, <<
                "service example.errors.Reserved RPC method Routes requires generated function "
                "routes, which is taken"
            >>},
            generate(["errors/reserved.proto"], <<>>)
        ),
        ?_assertEqual(
            {error, <<
                "service example.errors.ReservedDescriptorSet RPC method DescriptorSet requires "
                "generated function descriptor_set, which is taken"
            >>},
            generate(["errors/reserved_descriptor_set.proto"], <<>>)
        ),
        ?_assertEqual(
            {error,
                <<"example.errors.StreamUnary.Unary: COMPRESSION_STREAM requires a streaming method">>},
            generate(["errors/stream_unary.proto"], <<>>)
        ),
        ?_assertEqual(
            {error, <<
                "example.errors.DeliveryRequests.ServerStream: request_delivery DELIVERY_DROPPABLE "
                "requires a client-streaming or bidirectional method"
            >>},
            generate(["errors/delivery_requests.proto"], <<>>)
        ),
        ?_assertEqual(
            {error, <<
                "example.errors.DeliveryResponses.ClientStream: response_delivery DELIVERY_UNRELIABLE "
                "requires a server-streaming or bidirectional method"
            >>},
            generate(["errors/delivery_responses.proto"], <<>>)
        ),
        ?_assertEqual(
            {error, <<"example.errors.PriorityUrgency.Unary: priority urgency 8 is above 7">>},
            generate(["errors/priority_urgency.proto"], <<>>)
        ),
        ?_assertEqual(
            {error, <<"service Empty and the messages of empty.proto both require module empty">>},
            generate(["empty.proto"], <<"pb_suffix=">>)
        ),
        ?_assertEqual(
            {error, <<"unknown trevrpc-erlang option \"paths\"">>},
            generate(["empty.proto"], <<"paths=source_relative">>)
        ),
        ?_assertEqual(
            {error, <<"invalid msg_format \"tuples\": expected maps or records">>},
            generate(["empty.proto"], <<"msg_format=tuples">>)
        ),
        ?_assertEqual(
            {error,
                <<"invalid module_prefix \"My-\": expected lower-case letters, digits and underscores">>},
            generate(["empty.proto"], <<"module_prefix=My-">>)
        ),
        ?_assertEqual(
            {error, <<"malformed CodeGeneratorRequest">>}, response(<<255>>)
        )
    ]).

%% Proto3 optional fields, and no editions, which protoc then refuses to
%% hand the plugin.
features_test_() ->
    trevrpc_gen_test:generating(fun features/0).

features() ->
    Fields = trevrpc_gen_test:fields(
        iolist_to_binary(protoc_gen_trevrpc_erlang:generate(request(["empty.proto"], <<>>)))
    ),
    ?assertEqual([1], [Features || {2, {varint, Features}} <- Fields]).

%%% Names

snake_test_() ->
    [
        ?_assertEqual(Want, trevrpc_gen_names:snake(Name))
     || {Name, Want} <- [
            {<<"SayHello">>, <<"say_hello">>},
            {<<"HTTPRequest">>, <<"http_request">>},
            {<<"GetHTTPStatus">>, <<"get_http_status">>},
            {<<"GetV2">>, <<"get_v2">>},
            {<<"already_snake">>, <<"already_snake">>},
            {<<"Get_Foo">>, <<"get_foo">>},
            {<<"ID">>, <<"id">>},
            {<<"x">>, <<"x">>}
        ]
    ].

atom_test() ->
    ?assertEqual("'receive'", lists:flatten(trevrpc_gen_names:atom(<<"receive">>))),
    ?assertEqual("unary", lists:flatten(trevrpc_gen_names:atom(<<"unary">>))),
    ?assertEqual("'pkg.Msg'", lists:flatten(trevrpc_gen_names:atom(<<"pkg.Msg">>))).

module_name_test() ->
    Options = #{prefix => <<>>, pb_suffix => <<"_pb">>, service_suffix => <<>>},
    ?assertEqual(<<"bar_pb">>, trevrpc_gen_names:message_module(<<"foo/bar.proto">>, Options)),
    ?assertEqual(<<"my_file_pb">>, trevrpc_gen_names:message_module(<<"My-File.proto">>, Options)),
    ?assertEqual(
        <<"trevrpc_interop_v1_compressed_echo">>,
        trevrpc_gen_names:service_module(<<"trevrpc.interop.v1">>, <<"CompressedEcho">>, Options)
    ),
    ?assertEqual(<<"echo">>, trevrpc_gen_names:service_module(<<>>, <<"Echo">>, Options)).

%%% Helpers

proto_dir() ->
    filename:join(filename:dirname(?FILE), "proto").

%% The files generated for `Protos`, compiled and loaded; returns their
%% names.
load({ok, Files}) ->
    Dir = trevrpc_gen_test:scratch(),
    [ok = file:write_file(filename:join(Dir, Name), Content) || {Name, Content} <- Files],
    [
        begin
            Path = filename:join(Dir, binary_to_list(Name)),
            Opts = [binary, return, warnings_as_errors, warn_missing_spec, {i, Dir}],
            {ok, Module, Beam, []} = compile:file(Path, Opts),
            {module, Module} = code:load_binary(Module, Path, Beam)
        end
     || {Name, _} <- Files, filename:extension(Name) =:= <<".erl">>
    ],
    lists:sort([Name || {Name, _} <- Files]).

generated(Protos, Parameter) ->
    {ok, _} = generate(Protos, Parameter).

%% gpb can't read editions files: the plugin generates nothing for one to
%% generate, so that protoc refuses it after the response, which declares no
%% editions support, and refuses a file that imports one, naming it.
editions_test_() ->
    trevrpc_gen_test:generating(fun editions/0).

editions() ->
    ?assertEqual({ok, []}, generate(["editions/edition.proto"], <<>>)),
    ?assertEqual(
        {error, <<"editions/edition.proto: gpb cannot read the syntax \"editions\"">>},
        generate(["editions/importer.proto"], <<>>)
    ).

generate(Protos, Parameter) ->
    response(request(Protos, Parameter)).

%% The protos in test/proto, which import trevrpc/options.proto and, from
%% interop/proto, buf/validate/validate.proto.
request(Protos, Parameter) ->
    Root = filename:join([filename:dirname(?FILE), "..", "..", ".."]),
    Options = trevrpc_gen_test:options_dir(filename:join(Root, "proto")),
    Validate = filename:join([Root, "interop", "proto"]),
    trevrpc_gen_test:request(Protos, Parameter, [proto_dir(), Options, Validate]).

response(Request) ->
    trevrpc_gen_test:response(protoc_gen_trevrpc_erlang:generate(Request)).
