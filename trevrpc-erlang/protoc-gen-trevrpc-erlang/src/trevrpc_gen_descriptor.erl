-module(trevrpc_gen_descriptor).
-moduledoc """
Reads the protoc plugin request and writes its response.

Decodes the parts of `CodeGeneratorRequest` the generator needs, by hand:
gpb decodes descriptors only without the extensions on their options,
and the `trevrpc.method` method option is one. What it reads:

- the files to generate and the plugin parameter;
- per file, its name, package, syntax and services;
- per message, the types of its fields and whether they are marked
  `debug_redact`, for the compression of the methods that carry it;
- per method, its types, whether each side streams, and its
  `trevrpc.method` option.

The proto files also come back whole, as a `FileDescriptorSet`, which
gpb compiles the messages from, and file by file, extensions included,
for the descriptor sets that generated code embeds (see
descriptor_set/2).
""".

-export([decode_request/1, encode_response/1, to_generate/1, descriptor_set/2]).

-export_type([request/0, file/0, message/0, service/0, method/0, delivery/0, priority/0, response/0]).

-type request() :: #{
    files_to_generate := [binary()],
    parameter := binary(),
    files := [file()],
    file_set := binary()
}.

%% Messages are flattened, nested ones included, and named by their full
%% names, without the leading dot. `dependencies` are the names of the
%% files it imports, and `raw` its encoded `FileDescriptorProto`, without
%% its source code info.
-type file() :: #{
    name := binary(),
    package := binary(),
    %% `proto2` or `proto3`, `editions`, or empty for proto2.
    syntax := binary(),
    dependencies := [binary()],
    raw := binary(),
    messages := [message()],
    services := [service()]
}.

-type message() :: #{name := binary(), fields := [field()]}.

%% A field's type name is the full name of its message or enum type.
-type field() :: #{type_name := binary() | undefined, debug_redact := boolean()}.

-type service() :: #{name := binary(), methods := [method()]}.

%% trevrpc.Delivery: DELIVERY_UNSPECIFIED 0, DELIVERY_DROPPABLE 1,
%% DELIVERY_UNRELIABLE 2.
-type delivery() :: reliable | droppable | unreliable.

-type method() :: #{
    name := binary(),
    input := binary(),
    output := binary(),
    client_streaming := boolean(),
    server_streaming := boolean(),
    request_delivery := delivery(),
    response_delivery := delivery(),
    compression := non_neg_integer(),
    priority := priority() | undefined,
    early_data := boolean()
}.

%% A method's `priority` option, its urgency 3 when it sets none. The
%% urgency is as the schema has it, which check/2 bounds.
-type priority() :: #{urgency := non_neg_integer(), incremental := boolean()}.

-type response() :: #{
    error => binary(),
    supported_features => non_neg_integer(),
    files => [{binary(), iodata()}]
}.

%% The extension field of `trevrpc.method` on google.protobuf.MethodOptions.
-define(TREVRPC_METHOD, 58247).

%% The file that declares the `buf.validate` rules.
-define(VALIDATE_PROTO, <<"buf/validate/validate.proto">>).

-doc """
The files of a request to generate, in order, and every message of
the request by full name, which the methods' compression looks into.
""".
-spec to_generate(request()) -> {[file()], #{binary() => message()}}.
to_generate(#{files_to_generate := Names, files := Files}) ->
    ByName = #{Name => File || #{name := Name} = File <- Files},
    Messages = maps:from_list([
        {Name, Message}
     || #{messages := Ms} <- Files, #{name := Name} = Message <- Ms
    ]),
    {[maps:get(Name, ByName) || Name <- Names], Messages}.

-doc """
The encoded `FileDescriptorSet` of the file `Name` and every file it
imports, however indirectly, in the request's order, which lists a file
after its imports, or `none` when none of them is
`buf/validate/validate.proto`: the descriptors a protovalidate validator
reads the `buf.validate` rules of the file's messages from. Source code
info, which only documentation needs, is left out.
""".
-spec descriptor_set(request(), binary()) -> {ok, binary()} | none.
descriptor_set(#{files := Files}, Name) ->
    ByName = #{FileName => File || #{name := FileName} = File <- Files},
    Closure = imports([Name], ByName, #{}),
    case is_map_key(?VALIDATE_PROTO, Closure) of
        true ->
            {ok,
                iolist_to_binary([
                    bytes_field(1, Raw)
                 || #{name := FileName, raw := Raw} <- Files, is_map_key(FileName, Closure)
                ])};
        false ->
            none
    end.

imports([], _ByName, Seen) ->
    Seen;
imports([Name | Rest], ByName, Seen) when is_map_key(Name, Seen) ->
    imports(Rest, ByName, Seen);
imports([Name | Rest], ByName, Seen) ->
    %% protoc lists every file a request's files import.
    #{dependencies := Dependencies} = maps:get(Name, ByName),
    imports(Dependencies ++ Rest, ByName, Seen#{Name => true}).

-doc "Decodes a `CodeGeneratorRequest`.".
-spec decode_request(binary()) -> {ok, request()} | {error, binary()}.
decode_request(Bin) ->
    try fields(Bin) of
        Fields ->
            Raw = [File || {15, {bytes, File}} <- Fields],
            {ok, #{
                files_to_generate => [Name || {1, {bytes, Name}} <- Fields],
                parameter => last([Parameter || {2, {bytes, Parameter}} <- Fields], <<>>),
                files => [file(File) || File <- Raw],
                file_set => iolist_to_binary([bytes_field(1, File) || File <- Raw])
            }}
    catch
        throw:malformed -> {error, <<"malformed CodeGeneratorRequest">>}
    end.

%% FileDescriptorProto: name 1, package 2, dependency 3, message_type 4,
%% service 6, source_code_info 9, syntax 12.
file(Bin) ->
    Fields = fields(Bin),
    Package = last([Package || {2, {bytes, Package}} <- Fields], <<>>),
    #{
        name => last([Name || {1, {bytes, Name}} <- Fields], <<>>),
        package => Package,
        syntax => last([Syntax || {12, {bytes, Syntax}} <- Fields], <<>>),
        dependencies => [Dependency || {3, {bytes, Dependency}} <- Fields],
        raw => without_field(9, Bin),
        messages => lists:append([message(Message, Package) || {4, {bytes, Message}} <- Fields]),
        services => [service(Service) || {6, {bytes, Service}} <- Fields]
    }.

%% DescriptorProto: name 1, field 2, nested_type 3. Returns the message
%% and the messages nested in it.
message(Bin, Scope) ->
    Fields = fields(Bin),
    Name = trevrpc_gen_names:qualified(Scope, last([Name || {1, {bytes, Name}} <- Fields], <<>>)),
    [
        #{name => Name, fields => [field(Field) || {2, {bytes, Field}} <- Fields]}
        | lists:append([message(Nested, Name) || {3, {bytes, Nested}} <- Fields])
    ].

%% FieldDescriptorProto: type_name 6, options 8; FieldOptions:
%% debug_redact 16.
field(Bin) ->
    Fields = fields(Bin),
    Redact = lists:append([
        [Value =/= 0 || {16, {varint, Value}} <- fields(Options)]
     || {8, {bytes, Options}} <- Fields
    ]),
    #{
        type_name =>
            case last([TypeName || {6, {bytes, TypeName}} <- Fields], undefined) of
                <<".", Full/binary>> -> Full;
                Other -> Other
            end,
        debug_redact => last(Redact, false)
    }.

%% ServiceDescriptorProto: name 1, method 2.
service(Bin) ->
    Fields = fields(Bin),
    #{
        name => last([Name || {1, {bytes, Name}} <- Fields], <<>>),
        methods => [method(Method) || {2, {bytes, Method}} <- Fields]
    }.

%% MethodDescriptorProto: name 1, input_type 2, output_type 3, options 4,
%% client_streaming 5, server_streaming 6.
method(Bin) ->
    Fields = fields(Bin),
    Options = lists:append([
        [Trevrpc || {?TREVRPC_METHOD, {bytes, Trevrpc}} <- fields(MethodOptions)]
     || {4, {bytes, MethodOptions}} <- Fields
    ]),
    maps:merge(
        #{
            name => last([Name || {1, {bytes, Name}} <- Fields], <<>>),
            input => type_name(last([Input || {2, {bytes, Input}} <- Fields], <<>>)),
            output => type_name(last([Output || {3, {bytes, Output}} <- Fields], <<>>)),
            client_streaming => flag(5, Fields),
            server_streaming => flag(6, Fields)
        },
        method_options(iolist_to_binary(Options))
    ).

type_name(<<".", Full/binary>>) -> Full;
type_name(Name) -> Name.

%% trevrpc.MethodOptions: compression 5, priority 6, request_delivery 7,
%% response_delivery 8, early_data 9. Occurrences of a message merge, so its
%% fields are read from all of them as one.
method_options(Bin) ->
    Fields = fields(Bin),
    #{
        request_delivery => delivery(7, Fields),
        response_delivery => delivery(8, Fields),
        compression => last([Value || {5, {varint, Value}} <- Fields], 0),
        priority =>
            case [Priority || {6, {bytes, Priority}} <- Fields] of
                [] -> undefined;
                Priorities -> priority(iolist_to_binary(Priorities))
            end,
        early_data => flag(9, Fields)
    }.

%% trevrpc.Priority: urgency 1 (optional, 3 when unset), incremental 2.
priority(Bin) ->
    Fields = fields(Bin),
    #{
        urgency => last([Value || {1, {varint, Value}} <- Fields], 3),
        incremental => flag(2, Fields)
    }.

flag(Number, Fields) ->
    last([Value =/= 0 || {N, {varint, Value}} <- Fields, N =:= Number], false).

%% A delivery, where an enum value this generator does not know is
%% DELIVERY_UNSPECIFIED, as proto3 enums that are not closed have it.
delivery(Number, Fields) ->
    case last([Value || {N, {varint, Value}} <- Fields, N =:= Number], 0) of
        1 -> droppable;
        2 -> unreliable;
        _ -> reliable
    end.

last([], Default) -> Default;
last(Values, _Default) -> lists:last(Values).

%%% Wire format

%% The fields of a message, in order. Groups (wire types 3 and 4) are
%% malformed: no descriptor field is one.
fields(<<>>) ->
    [];
fields(Bin) ->
    {Number, Value, Next} = next_field(Bin),
    [{Number, Value} | fields(Next)].

%% The first field of a message's encoding, and the encoding after it.
next_field(Bin) ->
    {Tag, Rest} = varint(Bin),
    Number = Tag bsr 3,
    Number > 0 orelse throw(malformed),
    {Value, Next} =
        case Tag band 7 of
            0 ->
                {V, R} = varint(Rest),
                {{varint, V}, R};
            1 when byte_size(Rest) >= 8 ->
                <<V:8/binary, R/binary>> = Rest,
                {{fixed64, V}, R};
            2 ->
                {Length, R0} = varint(Rest),
                byte_size(R0) >= Length orelse throw(malformed),
                <<V:Length/binary, R/binary>> = R0,
                {{bytes, V}, R};
            5 when byte_size(Rest) >= 4 ->
                <<V:4/binary, R/binary>> = Rest,
                {{fixed32, V}, R};
            _ ->
                throw(malformed)
        end,
    {Number, Value, Next}.

%% A message's encoding without the occurrences of field `Number`, its
%% other fields kept byte for byte.
without_field(Number, Bin) ->
    iolist_to_binary(kept_fields(Number, Bin)).

kept_fields(_Number, <<>>) ->
    [];
kept_fields(Number, Bin) ->
    {N, _Value, Next} = next_field(Bin),
    Kept =
        case N of
            Number -> [];
            _ -> binary:part(Bin, 0, byte_size(Bin) - byte_size(Next))
        end,
    [Kept | kept_fields(Number, Next)].

varint(Bin) -> varint(Bin, 0, 0).

varint(<<0:1, B:7, Rest/binary>>, Shift, Acc) when Shift =< 63 ->
    {Acc bor (B bsl Shift), Rest};
varint(<<1:1, B:7, Rest/binary>>, Shift, Acc) when Shift < 63 ->
    varint(Rest, Shift + 7, Acc bor (B bsl Shift));
varint(_, _, _) ->
    throw(malformed).

encode_varint(Value) when Value < 16#80 ->
    <<Value>>;
encode_varint(Value) ->
    <<1:1, (Value band 16#7F):7, (encode_varint(Value bsr 7))/binary>>.

bytes_field(Number, Payload) ->
    [encode_varint((Number bsl 3) bor 2), encode_varint(iolist_size(Payload)), Payload].

-doc """
Encodes a `CodeGeneratorResponse`: error 1, supported_features 2,
and file 15 (File: name 1, content 15).
""".
-spec encode_response(response()) -> iodata().
encode_response(Response) ->
    [
        case Response of
            #{error := Error} -> bytes_field(1, Error);
            #{} -> []
        end,
        case Response of
            #{supported_features := Features} -> [encode_varint(2 bsl 3), encode_varint(Features)];
            #{} -> []
        end,
        [
            bytes_field(15, [bytes_field(1, Name), bytes_field(15, Content)])
         || {Name, Content} <- maps:get(files, Response, [])
        ]
    ].
