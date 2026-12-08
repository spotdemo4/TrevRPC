%% The generator end to end: protoc parses the protos in test/proto, and
%% protoc-gen-trevrpc-erlang's for the services they share, the generator
%% answers the request built from them, and the files it generates are
%% checked. test/gleam compiles and runs generated code.
%%
%% protoc must be on the PATH. TREVRPC_PROTO names the directory of
%% trevrpc/options.proto, the repository's proto/ by default.
-module(protoc_gen_trevrpc_gleam_tests).

-include_lib("eunit/include/eunit.hrl").

%% The files of a proto file: its Gleam module where its path says, and
%% gpb's module and the shim beside it.
gleam_files_test_() ->
    trevrpc_gen_test:generating(fun gleam_files/0).

gleam_files() ->
    {ok, Files} = generate(["nested/v1/point.proto"], <<>>),
    ?assertEqual(
        [
            <<"nested/v1/nested@v1@point_pb.erl">>,
            <<"nested/v1/nested@v1@point_pb.hrl">>,
            <<"nested/v1/nested@v1@point_shim.erl">>,
            <<"nested/v1/point.gleam">>
        ],
        lists:sort([Name || {Name, _} <- Files])
    ),
    {_, Gleam} = lists:keyfind(<<"nested/v1/point.gleam">>, 1, Files),
    ?assertNotEqual(nomatch, binary:match(Gleam, <<"pub type Point {\n  Point(\n    x: Int,">>)),
    {_, Pb} = lists:keyfind(<<"nested/v1/nested@v1@point_pb.hrl">>, 1, Files),
    %% gpb's record takes the Gleam constructor's name.
    ?assertNotEqual(nomatch, binary:match(Pb, <<"-record(point,">>)).

%% A file that imports trevrpc/options.proto generates with its imports, as
%% `trevrpc generate --gleam` asks: descriptor.proto's `MethodOptions` is
%% without the `trevrpc.method` field options.proto adds, so that the Gleam
%% module of descriptor.proto doesn't import that of options.proto, and gpb's
%% module of descriptor.proto holds one message Gleam names `MethodOptions`.
gleam_options_import_test_() ->
    trevrpc_gen_test:generating(fun gleam_options_import/0).

gleam_options_import() ->
    {ok, Files} = generate(
        ["methods.proto", "trevrpc/options.proto", "google/protobuf/descriptor.proto"], <<>>
    ),
    {_, Gleam} = lists:keyfind(<<"google/protobuf/descriptor.gleam">>, 1, Files),
    ?assertEqual(nomatch, binary:match(Gleam, <<"import trevrpc/options">>)),
    [_, Rest] = binary:split(Gleam, <<"pub type MethodOptions {">>),
    [MethodOptions | _] = binary:split(Rest, <<"\n}\n">>),
    ?assertNotEqual(nomatch, binary:match(MethodOptions, <<"idempotency_level:">>)),
    ?assertEqual(nomatch, binary:match(MethodOptions, <<"method:">>)),
    {_, Header} = lists:keyfind(<<"google/protobuf/google@protobuf@descriptor_pb.hrl">>, 1, Files),
    ?assertMatch({match, [_]}, re:run(Header, <<"-record\\(method_options,">>, [global])).

%% Files gpb can only tell apart by their directories, which Gleam generates
%% together: a file with the base name of trevrpc/options.proto, beside it,
%% and two files of one base name, the one importing the other.
gleam_file_names_test_() ->
    trevrpc_gen_test:generating(fun gleam_file_names/0).

gleam_file_names() ->
    {ok, Options} = generate(["options.proto", "trevrpc/options.proto"], <<>>),
    Names = [Name || {Name, _} <- Options],
    ?assert(lists:member(<<"options.gleam">>, Names)),
    ?assert(lists:member(<<"trevrpc/options.gleam">>, Names)),
    {ok, Things} = generate(["files/app/thing.proto", "files/lib/thing.proto"], <<>>),
    {_, App} = lists:keyfind(<<"files/app/thing.gleam">>, 1, Things),
    ?assertNotEqual(nomatch, binary:match(App, <<"import files/lib/thing">>)),
    ?assert(lists:keymember(<<"files/lib/files@lib@thing_pb.erl">>, 1, Things)).

%% gpb writes a few introspection functions from maps keyed by the records'
%% atoms, whose order varies with when the VM made them: their clauses come
%% out sorted, the clause for anything else last, so that the module is the
%% same from one run to the next. Here on a module the plugin writes, whose
%% clauses this VM may have put in order already; sorted_clauses_test in
%% protoc-gen-trevrpc-erlang's tests checks the sorting itself.
gleam_sorted_introspection_test_() ->
    trevrpc_gen_test:generating(fun gleam_sorted_introspection/0).

gleam_sorted_introspection() ->
    {ok, Files} = generate(["methods.proto"], <<>>),
    Modules = [Data || {Name, Data} <- Files, lists:suffix("_pb.erl", binary_to_list(Name))],
    ?assertNotEqual([], Modules),
    lists:foreach(
        fun(Module) ->
            Lines = binary:split(iolist_to_binary(Module), <<"\n">>, [global]),
            lists:foreach(
                fun(Function) ->
                    Clauses = [
                        L
                     || L <- Lines,
                        binary:match(L, <<Function/binary, "(">>) =:= {0, byte_size(Function) + 1}
                    ],
                    {Named, [Last]} = lists:split(length(Clauses) - 1, Clauses),
                    ?assertEqual(lists:sort(Named), Named),
                    ?assertMatch({match, _}, re:run(Last, <<"^[a-z_]+\\(E\\) ->">>))
                end,
                [
                    <<"get_proto_by_msg_name_as_fqbin">>,
                    <<"get_proto_by_service_name_as_fqbin">>,
                    <<"get_proto_by_enum_name_as_fqbin">>,
                    <<"get_protos_by_pkg_name_as_fqbin">>
                ]
            )
        end,
        Modules
    ),
    %% Its messages, more than a few.
    [Methods] = Modules,
    ?assert(
        length(binary:matches(iolist_to_binary(Methods), <<"\nget_proto_by_msg_name_as_fqbin(<<">>)) >
            2
    ).

%% A service without methods gets a Handlers record without fields, which
%% its routes take, as the Erlang plugin's take handlers, and no routes; its
%% module imports only the server it names.
gleam_service_without_methods_test_() ->
    trevrpc_gen_test:generating(fun gleam_service_without_methods/0).

gleam_service_without_methods() ->
    {ok, Files} = generate(["empty.proto"], <<>>),
    {_, Service} = lists:keyfind(<<"empty_trevrpc.gleam">>, 1, Files),
    Has = fun(Text) -> ?assertNotEqual(nomatch, binary:match(Service, Text), Text) end,
    Has(<<"\nimport trevrpc/server\n\n">>),
    Has(<<"pub type Handlers {\n  Handlers\n}\n">>),
    Has(<<"pub fn routes(_handlers: Handlers) -> List(server.Route) {\n  []\n}\n">>),
    ?assertEqual(1, length(binary:matches(Service, <<"\nimport ">>))).

%% A service gets a module beside its file's, over the Gleam binding: a method
%% description, a handler and a client function per method, and routes.
gleam_service_test_() ->
    trevrpc_gen_test:generating(fun gleam_service/0).

gleam_service() ->
    {ok, Files} = generate(["methods.proto"], <<>>),
    {_, Service} = lists:keyfind(<<"methods_trevrpc.gleam">>, 1, Files),
    Has = fun(Text) -> ?assertNotEqual(nomatch, binary:match(Service, Text), Text) end,
    Has(<<"import methods\n">>),
    Has(<<"pub type Handlers {">>),
    Has(<<"pub fn routes(handlers: Handlers) -> List(server.Route) {">>),
    Has(<<"server.unary(unary_method(), handlers.unary),">>),
    Has(<<"server.bidi(bidi_method(), handlers.bidi),">>),
    Has(<<"path: \"/example.methods.v1.Methods/GetHTTPStatus\",">>),
    Has(<<"pub fn get_http_status(\n">>),
    %% receive is no Gleam keyword, but its Erlang atom is quoted.
    Has(<<"pub fn receive(\n">>),
    Has(<<"client.client_stream(channel, client_stream_method(), options)">>),
    %% The trevrpc.method options.
    Has(<<"request_delivery: schema.Unreliable,">>),
    Has(<<"response_delivery: schema.Unreliable,">>),
    Has(<<"request_delivery: schema.Droppable,">>),
    Has(<<"response_delivery: schema.Reliable,">>),
    Has(<<"response_compression: schema.StreamCompression,">>),
    Has(<<"import gleam/option\n">>),
    Has(<<"priority: option.Some(schema.Priority(urgency: 6, incremental: False)),">>),
    Has(<<"priority: option.None,">>).

%% A service whose file imports buf/validate/validate.proto, here through
%% another file, returns the file's descriptor set from its shim, which
%% embeds it once for all the file's services.
gleam_descriptor_set_test_() ->
    trevrpc_gen_test:generating(fun gleam_descriptor_set/0).

gleam_descriptor_set() ->
    {ok, Files} = generate(["validated/v1/service.proto"], <<>>),
    {_, Service} = lists:keyfind(<<"validated/v1/validated_trevrpc.gleam">>, 1, Files),
    ?assertNotEqual(
        nomatch,
        binary:match(
            Service,
            <<
                "@external(erlang, \"validated@v1@service_shim\", \"descriptor_set\")\n"
                "pub fn descriptor_set() -> BitArray\n"
            >>
        )
    ),
    ShimName = <<"validated/v1/validated@v1@service_shim.erl">>,
    {_, Shim} = lists:keyfind(ShimName, 1, Files),
    Dir = trevrpc_gen_test:scratch(),
    Path = filename:join(Dir, "validated@v1@service_shim.erl"),
    ok = file:write_file(Path, Shim),
    {ok, Module, Beam} = compile:file(Path, [binary, warnings_as_errors]),
    {module, Module} = code:load_binary(Module, Path, Beam),
    Set = Module:descriptor_set(),
    Names = [
        Name
     || {1, {bytes, File}} <- trevrpc_gen_test:fields(Set),
        {1, {bytes, Name}} <- trevrpc_gen_test:fields(File)
    ],
    ?assert(lists:member(<<"buf/validate/validate.proto">>, Names)),
    ?assertEqual(<<"validated/v1/service.proto">>, lists:last(Names)),
    %% Without the import, a service has none.
    {ok, Plain} = generate(["methods.proto"], <<>>),
    {_, PlainService} = lists:keyfind(<<"methods_trevrpc.gleam">>, 1, Plain),
    ?assertEqual(nomatch, binary:match(PlainService, <<"descriptor_set">>)).

%% A file with enums and no messages: gpb's module has no records.
gleam_enums_test_() ->
    trevrpc_gen_test:generating(fun gleam_enums/0).

gleam_enums() ->
    {ok, Files} = generate(["gleamgen/enums.proto"], <<>>),
    {_, Gleam} = lists:keyfind(<<"gleamgen/enums.gleam">>, 1, Files),
    ?assertNotEqual(nomatch, binary:match(Gleam, <<"pub type Level {\n  LevelUnspecified\n">>)),
    {_, Shim} = lists:keyfind(<<"gleamgen/gleamgen@enums_shim.erl">>, 1, Files),
    ?assertEqual(nomatch, binary:match(Shim, <<"-export">>)).

%% messages_only writes gpb's files alone, as they are without it: the
%% trevrpc code generator writes the rest itself.
gleam_messages_only_test_() ->
    trevrpc_gen_test:generating(fun gleam_messages_only/0).

gleam_messages_only() ->
    Protos = ["methods.proto", "nested/v1/point.proto"],
    {ok, Whole} = generate(Protos, <<>>),
    Messages = [File || {Name, _} = File <- Whole, is_pb(Name)],
    ?assertEqual(
        [
            <<"methods_pb.erl">>,
            <<"methods_pb.hrl">>,
            <<"nested/v1/nested@v1@point_pb.erl">>,
            <<"nested/v1/nested@v1@point_pb.hrl">>
        ],
        lists:sort([Name || {Name, _} <- Messages])
    ),
    ?assertEqual({ok, Messages}, generate(Protos, <<"messages_only">>)),
    ?assertEqual({ok, Messages}, generate(Protos, <<"messages_only,messages_only">>)).

is_pb(Name) ->
    lists:any(fun(Suffix) -> binary:longest_common_suffix([Name, Suffix]) =:= 7 end, [
        <<"_pb.erl">>, <<"_pb.hrl">>
    ]).

%% messages_only runs every check the whole plugin does, so that an error
%% reads the same from either half of the code generator's Gleam.
gleam_messages_only_errors_test_() ->
    trevrpc_gen_test:generating(
        [
            ?_assertEqual(
                generate([Proto], <<>>),
                generate([Proto], <<"messages_only">>)
            )
         || Proto <- [
                "gleamgen/both.proto",
                "gleamgen/names.proto",
                "gleamgen/types.proto",
                "gleamgen/Upper.proto",
                "errors/collision.proto"
            ]
        ] ++
            [
                ?_assertEqual(
                    {error, <<
                        "protoc-gen-trevrpc-gleam takes no parameters but messages_only, got \"x\""
                    >>},
                    generate(["empty.proto"], <<"messages_only,x">>)
                ),
                ?_assertEqual(
                    {error,
                        <<"protoc-gen-trevrpc-gleam takes no parameters but messages_only, got \"messages_only=true\"">>},
                    generate(["empty.proto"], <<"messages_only=true">>)
                )
            ]
    ).

gleam_errors_test_() ->
    trevrpc_gen_test:generating([
        ?_assertEqual(
            {error,
                <<"protoc-gen-trevrpc-gleam takes no parameters but messages_only, got \"x=y\"">>},
            generate(["empty.proto"], <<"x=y">>)
        ),
        ?_assertEqual(
            {error, <<
                "gleamgen/both.proto: two messages this file uses would both be Gleam's point, "
                "which a gpb module cannot tell apart"
            >>},
            generate(["gleamgen/both.proto"], <<>>)
        ),
        ?_assertEqual(
            {error,
                <<"gleamgen/names.proto: service gleamgen.Names: two Gleam functions are named foo_method">>},
            generate(["gleamgen/names.proto"], <<>>)
        ),
        %% The Erlang plugin's checks of methods apply.
        ?_assertEqual(
            {error, <<
                "service example.errors.Collision RPC methods GetFoo and Get_Foo both require "
                "generated function get_foo"
            >>},
            generate(["errors/collision.proto"], <<>>)
        ),
        ?_assertEqual(
            {error, <<"two Gleam types are named ShapeKind">>},
            generate(["gleamgen/types.proto"], <<>>)
        ),
        ?_assertEqual(
            {error, <<"gleamgen.Labels: two fields are labelled ab in Gleam">>},
            generate(["gleamgen/labels.proto"], <<>>)
        ),
        ?_assertEqual(
            {error, <<"Gleam type Result is taken by Gleam itself">>},
            generate(["gleamgen/taken.proto"], <<>>)
        ),
        ?_assertEqual(
            {error, <<
                "gleamgen/Upper.proto: a Gleam module needs a path of lower-case letters, digits "
                "and underscores, each part starting with a letter"
            >>},
            generate(["gleamgen/Upper.proto"], <<>>)
        )
    ]).

%% As the Gleam compiler's to_snake_case and to_upper_camel_case, with
%% which it names constructors' atoms and modules' types.
gleam_names_test_() ->
    [
        ?_assertEqual(Want, trevrpc_gen_gleam:gleam_snake(Name))
     || {Name, Want} <- [
            {<<"ShapeStyle">>, <<"shape_style">>},
            {<<"HTTPStatus">>, <<"h_t_t_p_status">>},
            {<<"Point3D">>, <<"point3_d">>},
            {<<"End">>, <<"end">>},
            {<<"Ok">>, <<"ok">>}
        ]
    ] ++
        [
            ?_assertEqual(Want, trevrpc_gen_gleam:upper_camel(Name))
         || {Name, Want} <- [
                {<<"login_user">>, <<"LoginUser">>},
                {<<"Int_Value">>, <<"IntValue">>},
                {<<"wibble">>, <<"Wibble">>},
                {<<"Wibble">>, <<"Wibble">>},
                {<<"wibble__wobble_">>, <<"WibbleWobble">>},
                {<<"Shape_Style">>, <<"ShapeStyle">>},
                {<<>>, <<>>}
            ]
        ].

%%% Helpers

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
    Test = filename:dirname(?FILE),
    Dirs = [
        filename:join(Test, "proto"),
        filename:join([Test, "..", "_checkouts", "protoc_gen_trevrpc_erlang", "test", "proto"]),
        trevrpc_gen_test:options_dir(filename:join([Test, "..", "..", "..", "proto"])),
        %% buf/validate/validate.proto
        filename:join([Test, "..", "..", "..", "interop", "proto"])
    ],
    Request = trevrpc_gen_test:request(Protos, Parameter, Dirs),
    trevrpc_gen_test:response(protoc_gen_trevrpc_gleam:generate(Request)).
