package zip.trev.trevrpc.generator

import com.google.protobuf.ByteString
import com.google.protobuf.DescriptorProtos.DescriptorProto
import com.google.protobuf.DescriptorProtos.Edition
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto
import com.google.protobuf.DescriptorProtos.EnumOptions
import com.google.protobuf.DescriptorProtos.FeatureSet
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto
import com.google.protobuf.DescriptorProtos.FieldOptions
import com.google.protobuf.DescriptorProtos.FileDescriptorProto
import com.google.protobuf.DescriptorProtos.FileOptions
import com.google.protobuf.DescriptorProtos.MessageOptions
import com.google.protobuf.DescriptorProtos.MethodDescriptorProto
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto
import com.google.protobuf.UnknownFieldSet
import com.google.protobuf.compiler.PluginProtos.CodeGeneratorRequest
import com.google.protobuf.compiler.PluginProtos.CodeGeneratorResponse
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/**
 * The generator on editions files, which the tests here describe by hand: protoc leaves the
 * features of a file as its author wrote them, and the plugin resolves what it needs of them.
 * GeneratedCodeCompilationTest checks the same rules against protoc's Java code and protobuf-java's
 * descriptors.
 */
class EditionsTest {
    @Test
    fun `supports every edition from proto2 to 2024`() {
        val response = generate(request(file().addMessageType(requestMessage(emptyList()))))

        assertEquals("", response.error)
        assertEquals(
            (
                CodeGeneratorResponse.Feature.FEATURE_PROTO3_OPTIONAL_VALUE or
                    CodeGeneratorResponse.Feature.FEATURE_SUPPORTS_EDITIONS_VALUE
            ).toLong(),
            response.supportedFeatures,
        )
        assertEquals(Edition.EDITION_PROTO2_VALUE, response.minimumEdition)
        assertEquals(Edition.EDITION_2024_VALUE, response.maximumEdition)
    }

    @Test
    fun `refuses an edition after 2024 or one it does not know`() {
        val later = generate(request(file().setEdition(Edition.EDITION_2026)))
        assertTrue("uses edition 2026" in later.error && "supports PROTO2 to 2024" in later.error, later.error)
        assertTrue(later.fileList.isEmpty())

        // protobuf-java keeps the number of an edition it has no name for out of the file's edition,
        // so a file of editions with none has an edition it doesn't know.
        val unknown = generate(request(file().clearEdition()))
        assertTrue("uses edition UNKNOWN" in unknown.error, unknown.error)

        // A dependency of a later edition may be what the codecs read, so it is refused too.
        val dependency = file().setName("later.proto").setEdition(Edition.EDITION_2026)
        val dependent = generate(request(file(), dependency))
        assertTrue("\"later.proto\" uses edition 2026" in dependent.error, dependent.error)
    }

    @Test
    fun `lists the group tag of a message field with the delimited encoding`() {
        val fields =
            listOf(
                message("delimited", 1, ".a.Request", FieldDescriptorProto.Label.LABEL_OPTIONAL, delimited = true),
                message("prefixed", 2, ".a.Request"),
                message("groups", 3, ".a.Request", FieldDescriptorProto.Label.LABEL_REPEATED, delimited = true),
                scalar("packed", 4, FieldDescriptorProto.Type.TYPE_INT32, FieldDescriptorProto.Label.LABEL_REPEATED),
                scalar("text", 5, FieldDescriptorProto.Type.TYPE_STRING),
            )
        val response = generate(request(file().addMessageType(requestMessage(fields))))

        assertEquals("", response.error)
        // Field 1 and 3 as groups (3), field 2 and 5 length-delimited (2), field 4 a varint or packed.
        assertEquals(listOf(11, 18, 27, 32, 34, 42), wireTags(response))
    }

    @Test
    fun `inherits the message encoding of the file and lets a field take it back`() {
        val entry =
            DescriptorProto
                .newBuilder()
                .setName("CountsEntry")
                .setOptions(MessageOptions.newBuilder().setMapEntry(true))
                .build()
        val fields =
            listOf(
                message("inherited", 1, ".a.Request"),
                message("prefixed", 2, ".a.Request", delimited = false),
                message("many", 3, ".a.Request", FieldDescriptorProto.Label.LABEL_REPEATED),
                // Map entries are length-prefixed whatever the file says.
                message("counts", 4, ".a.Request.CountsEntry", FieldDescriptorProto.Label.LABEL_REPEATED),
                scalar("text", 5, FieldDescriptorProto.Type.TYPE_STRING),
            )
        val file =
            file()
                .setOptions(FileOptions.newBuilder().setFeatures(encoding(FeatureSet.MessageEncoding.DELIMITED)))
                .addMessageType(requestMessage(fields).addNestedType(entry))

        val response = generate(request(file))

        assertEquals("", response.error)
        assertEquals(listOf(11, 18, 27, 34, 42), wireTags(response))
    }

    @Test
    fun `lists the group tag of a proto2 group`() {
        val group = scalar("legacy", 1, FieldDescriptorProto.Type.TYPE_GROUP)
        val response = generate(request(file().clearEdition().setSyntax("proto2").addMessageType(requestMessage(listOf(group)))))

        assertEquals("", response.error)
        assertEquals(listOf(11), wireTags(response))
    }

    @Test
    fun `nests the types of a file before edition 2024 by its java_multiple_files option`() {
        assertEquals("a.Greeter.Request", javaType(file().setEdition(Edition.EDITION_2023)))
        assertEquals(
            "a.Request",
            javaType(file().setEdition(Edition.EDITION_2023).setOptions(FileOptions.newBuilder().setJavaMultipleFiles(true))),
        )
        assertEquals("a.Greeter.Request", javaType(file().clearEdition().setSyntax("proto3")))
        assertEquals(
            "a.Request",
            javaType(file().clearEdition().setSyntax("proto3").setOptions(FileOptions.newBuilder().setJavaMultipleFiles(true))),
        )
    }

    @Test
    fun `makes the types of an edition 2024 file classes of the package unless they nest`() {
        assertEquals("a.Request", javaType(file()))
        assertEquals("a.GreeterProto.Request", javaType(file(), nest = NEST_IN_FILE_CLASS_YES))
        // NO is what an unset feature means in edition 2024, and LEGACY, which a file can't set, is
        // java_multiple_files, which its edition removes.
        assertEquals("a.Request", javaType(file(), nest = 1))
        assertEquals("a.GreeterProto.Request", javaType(file(), nest = 3))
    }

    @Test
    fun `names the outer class of an edition 2024 file after the file with Proto`() {
        assertEquals("a.GreeterProto.Request", javaType(file(), nest = NEST_IN_FILE_CLASS_YES))
        assertEquals("a.GreeterProtoProto.Request", javaType(file().setName("api/greeter_proto.proto"), nest = NEST_IN_FILE_CLASS_YES))
        assertEquals("a.MixedCASEFileProto.Request", javaType(file().setName("_mixed_CASE_file.proto"), nest = NEST_IN_FILE_CLASS_YES))
        assertEquals("a.TrailingHash_Proto.Request", javaType(file().setName("trailing_hash#.proto"), nest = NEST_IN_FILE_CLASS_YES))
        assertEquals("a.CustomExtensionRpcProto.Request", javaType(file().setName("custom_extension.rpc"), nest = NEST_IN_FILE_CLASS_YES))
        assertEquals(
            "a.Custom.Request",
            javaType(file().setOptions(FileOptions.newBuilder().setJavaOuterClassname("Custom")), nest = NEST_IN_FILE_CLASS_YES),
        )
    }

    @Test
    fun `adds OuterClass to an outer class named like a type before edition 2024, nested or not`() {
        val holder = DescriptorProto.newBuilder().setName("Holder").addNestedType(DescriptorProto.newBuilder().setName("Greeter"))
        val enumHolder =
            DescriptorProto
                .newBuilder()
                .setName("EnumHolder")
                .addEnumType(EnumDescriptorProto.newBuilder().setName("Greeter"))
        for (declaring in listOf(holder, enumHolder)) {
            val file = file().setEdition(Edition.EDITION_2023).addMessageType(declaring)
            assertEquals("a.GreeterOuterClass.Request", javaType(file))
        }
        val service = file().setEdition(Edition.EDITION_2023).addService(ServiceDescriptorProto.newBuilder().setName("Greeter"))
        assertEquals("a.GreeterOuterClass.Request", javaType(service))
        val enum = file().setEdition(Edition.EDITION_2023).addEnumType(EnumDescriptorProto.newBuilder().setName("Greeter"))
        assertEquals("a.GreeterOuterClass.Request", javaType(enum))
    }

    @Test
    fun `refuses an outer class that a type of an edition 2024 file or its fallback has the name of`() {
        val taken = DescriptorProto.newBuilder().setName("Holder").addNestedType(DescriptorProto.newBuilder().setName("GreeterProto"))
        val nested = generate(request(file().addMessageType(taken)))
        assertTrue("requires an explicit java_outer_classname" in nested.error && "\"GreeterProto\"" in nested.error, nested.error)

        val service = generate(request(file().addService(ServiceDescriptorProto.newBuilder().setName("GreeterProto"))))
        assertTrue("\"GreeterProto\" conflicts" in service.error, service.error)

        // Before edition 2024, OuterClass is the fallback, and a type can have its name too.
        val both =
            file()
                .setEdition(Edition.EDITION_2023)
                .addMessageType(DescriptorProto.newBuilder().setName("Greeter"))
                .addMessageType(DescriptorProto.newBuilder().setName("GreeterOuterClass"))
        val outer = generate(request(both))
        assertTrue("\"GreeterOuterClass\" conflicts" in outer.error, outer.error)

        // An explicit name is not derived, so it has no fallback to refuse.
        val explicit =
            file()
                .setOptions(FileOptions.newBuilder().setJavaOuterClassname("Custom"))
                .addMessageType(DescriptorProto.newBuilder().setName("GreeterProto"))
                .addMessageType(DescriptorProto.newBuilder().setName("Request"))
        assertEquals("", generate(request(explicit)).error)
    }

    @Test
    fun `reserves the names of the types of an edition 2024 file that do not nest`() {
        fun reply(
            nest: Long?,
            enum: Boolean,
        ): CodeGeneratorResponse {
            val features = nest?.let(::nestInFileClass) ?: FeatureSet.getDefaultInstance()
            val file = file().addMessageType(DescriptorProto.newBuilder().setName("Request"))
            if (enum) {
                file
                    .addEnumType(
                        EnumDescriptorProto.newBuilder().setName("SvcClient").setOptions(EnumOptions.newBuilder().setFeatures(features)),
                    )
            } else {
                file
                    .addMessageType(
                        DescriptorProto.newBuilder().setName("SvcClient").setOptions(MessageOptions.newBuilder().setFeatures(features)),
                    )
            }
            return generate(request(file))
        }
        for (enum in listOf(false, true)) {
            val flat = reply(nest = null, enum = enum)
            assertTrue("\"class a.SvcClient\" conflicts" in flat.error, flat.error)
            // A type in the outer class is no class of the package for the client to conflict with.
            assertEquals("", reply(nest = NEST_IN_FILE_CLASS_YES, enum = enum).error)
        }
    }

    @Test
    fun `refuses a malformed java feature`() {
        val malformed =
            FeatureSet
                .newBuilder()
                .setUnknownFields(
                    UnknownFieldSet
                        .newBuilder()
                        .addField(
                            JAVA_FEATURES,
                            UnknownFieldSet.Field
                                .newBuilder()
                                .addLengthDelimited(ByteString.copyFrom(byteArrayOf(0x08)))
                                .build(),
                        ).build(),
                ).build()
        val file =
            file()
                .addMessageType(DescriptorProto.newBuilder().setName("Odd").setOptions(MessageOptions.newBuilder().setFeatures(malformed)))

        val response = generate(request(file))

        assertTrue("malformed (pb.java) feature" in response.error, response.error)
    }

    /** The Java class the codec parses the request of an `a.Request` with, in [file] whose Request has the nest_in_file_class feature [nest]. */
    private fun javaType(
        file: FileDescriptorProto.Builder,
        nest: Long? = null,
    ): String {
        val features = nest?.let(::nestInFileClass) ?: FeatureSet.getDefaultInstance()
        val request =
            DescriptorProto
                .newBuilder()
                .setName("Request")
                .setOptions(MessageOptions.newBuilder().setFeatures(features))
        val response = generate(request(file.addMessageType(request)))
        assertEquals("", response.error)
        return Regex("parse = (.+)::parseFrom").find(response.fileList.single().content)!!.groupValues[1]
    }

    /** The tags of the codec of `a.Request`. */
    private fun wireTags(response: CodeGeneratorResponse): List<Int> =
        response.fileList
            .single()
            .content
            .lines()
            .single { "wireTypes = " in it }
            .substringAfter("ProtobufWireTypes(")
            .substringBefore(")")
            .split(", ")
            .map(String::toInt)

    /** An edition 2024 file `api/greeter.proto` of package `a`, with a service whose method is `Svc.Get`, on `a.Request`. */
    private fun file(): FileDescriptorProto.Builder =
        FileDescriptorProto
            .newBuilder()
            .setName("api/greeter.proto")
            .setPackage("a")
            .setSyntax("editions")
            .setEdition(Edition.EDITION_2024)
            .addService(
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("Svc")
                    .addMethod(
                        MethodDescriptorProto
                            .newBuilder()
                            .setName("Get")
                            .setInputType(".a.Request")
                            .setOutputType(".a.Request"),
                    ),
            )

    /** A request to generate the last of [files], which may import the others. */
    private fun request(vararg files: FileDescriptorProto.Builder): CodeGeneratorRequest {
        val built = files.map(FileDescriptorProto.Builder::build)
        return CodeGeneratorRequest
            .newBuilder()
            .addFileToGenerate(built.last().name)
            .addAllProtoFile(built)
            .build()
    }

    /** A message `Request` of [fields], which the file's service uses. */
    private fun requestMessage(fields: List<FieldDescriptorProto>): DescriptorProto.Builder =
        DescriptorProto.newBuilder().setName("Request").addAllField(fields)

    private fun scalar(
        name: String,
        number: Int,
        type: FieldDescriptorProto.Type,
        label: FieldDescriptorProto.Label = FieldDescriptorProto.Label.LABEL_OPTIONAL,
    ): FieldDescriptorProto =
        FieldDescriptorProto
            .newBuilder()
            .setName(name)
            .setNumber(number)
            .setType(type)
            .setLabel(label)
            .build()

    /** A message field, with the delimited encoding if [delimited] is true, the length-prefixed one if false, and the file's if null. */
    private fun message(
        name: String,
        number: Int,
        typeName: String,
        label: FieldDescriptorProto.Label = FieldDescriptorProto.Label.LABEL_OPTIONAL,
        delimited: Boolean? = null,
    ): FieldDescriptorProto {
        val field =
            scalar(name, number, FieldDescriptorProto.Type.TYPE_MESSAGE, label)
                .toBuilder()
                .setTypeName(typeName)
        if (delimited != null) {
            val encoding = if (delimited) FeatureSet.MessageEncoding.DELIMITED else FeatureSet.MessageEncoding.LENGTH_PREFIXED
            field.setOptions(FieldOptions.newBuilder().setFeatures(encoding(encoding)))
        }
        return field.build()
    }

    private fun encoding(encoding: FeatureSet.MessageEncoding): FeatureSet = FeatureSet.newBuilder().setMessageEncoding(encoding).build()

    /** `features.(pb.java).nest_in_file_class = [value]`, as protoc leaves it in a file's features: an unknown field. */
    private fun nestInFileClass(value: Long): FeatureSet =
        FeatureSet
            .newBuilder()
            .setUnknownFields(
                UnknownFieldSet
                    .newBuilder()
                    .addField(
                        JAVA_FEATURES,
                        UnknownFieldSet.Field
                            .newBuilder()
                            .addLengthDelimited(
                                UnknownFieldSet
                                    .newBuilder()
                                    .addField(
                                        NEST_IN_FILE_CLASS,
                                        UnknownFieldSet.Field
                                            .newBuilder()
                                            .addVarint(value)
                                            .build(),
                                    ).build()
                                    .toByteString(),
                            ).build(),
                    ).build(),
            ).build()

    private companion object {
        /** The extension number of `pb.java` on `FeatureSet`, and the field number of `nest_in_file_class` in it. */
        const val JAVA_FEATURES = 1001
        const val NEST_IN_FILE_CLASS = 5

        /** `pb.JavaFeatures.NestInFileClass.YES`. */
        const val NEST_IN_FILE_CLASS_YES = 2L
    }
}
