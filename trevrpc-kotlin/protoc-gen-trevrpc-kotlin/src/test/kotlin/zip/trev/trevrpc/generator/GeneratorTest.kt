package zip.trev.trevrpc.generator

import com.google.protobuf.ByteString
import com.google.protobuf.CodedOutputStream
import com.google.protobuf.DescriptorProtos
import com.google.protobuf.DescriptorProtos.DescriptorProto
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto
import com.google.protobuf.DescriptorProtos.FieldOptions
import com.google.protobuf.DescriptorProtos.FileDescriptorProto
import com.google.protobuf.DescriptorProtos.FileOptions
import com.google.protobuf.DescriptorProtos.MethodDescriptorProto
import com.google.protobuf.DescriptorProtos.MethodOptions
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto
import com.google.protobuf.Descriptors
import com.google.protobuf.UnknownFieldSet
import com.google.protobuf.WireFormat
import com.google.protobuf.compiler.PluginProtos.CodeGeneratorRequest
import com.google.protobuf.compiler.PluginProtos.CodeGeneratorResponse
import org.jetbrains.kotlin.cli.common.ExitCode
import org.jetbrains.kotlin.cli.common.messages.MessageRenderer
import org.jetbrains.kotlin.cli.common.messages.PrintingMessageCollector
import org.jetbrains.kotlin.cli.jvm.K2JVMCompiler
import org.jetbrains.kotlin.config.Services
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.PrintStream
import java.nio.file.Files
import java.nio.file.Path
import javax.tools.ToolProvider
import kotlin.io.path.createDirectories
import kotlin.io.path.extension
import kotlin.io.path.isRegularFile
import kotlin.io.path.readText

class GeneratorTest {
    @Test
    fun `generates golden API for all RPC shapes`() {
        val response = generate(shapesRequest())

        assertEquals("", response.error)
        assertEquals("example/generated/greeter.trevrpc.kt", response.fileList.single().name)
        val content = response.fileList.single().content
        assertFalse(Regex("fun \\w+(Envelope|Call|Response)\\(").containsMatchIn(content))
        assertEquals(golden("all-shapes.txt"), snapshot(content))
    }

    @Test
    fun `generates golden API for options imports nested messages collisions and escaping`() {
        val response = generate(collisionsRequest())

        assertEquals("", response.error)
        assertEquals("example/class/collision.rpc.kt", response.fileList.single().name)
        assertEquals(golden("collisions.txt"), snapshot(response.fileList.single().content))
    }

    @Test
    fun `rejects unknown options in the protocol response`() {
        val response = generate(CodeGeneratorRequest.newBuilder().setParameter("unknown=value").build())

        assertEquals("unknown trevrpc-kotlin option \"unknown\"", response.error)
        assertTrue(response.fileList.isEmpty())
    }

    @Test
    fun `permits normalized RPC overloads with distinct source JVM and constant signatures`() {
        val file =
            collisionFile(
                "api/normalized.proto",
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("Names")
                    .addMethod(method("Foo_Bar", ".collision.Request", ".collision.Reply"))
                    .addMethod(method("Foo__Bar", ".collision.OtherRequest", ".collision.Reply"))
                    .build(),
            )

        val response = generate(request(file))

        assertEquals("", response.error)
        val content = response.fileList.single().content
        assertEquals(2, Regex("fun fooBar\\(").findAll(content).count())
        assertTrue(content.contains("NAMES_FOO_BAR_PATH"))
        assertTrue(content.contains("NAMES_FOO__BAR_PATH"))
    }

    @Test
    fun `rejects actual normalized source signature collisions`() {
        val file =
            collisionFile(
                "api/normalized-source.proto",
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("Names")
                    .addMethod(method("Foo_Bar", ".collision.Request", ".collision.Reply"))
                    .addMethod(method("Foo__Bar", ".collision.Request", ".collision.Reply"))
                    .build(),
            )

        assertDeterministicCollision(
            request(file),
            "fun collision.generated.NamesClient.fooBar(collision.generated.Request, zip.trev.trevrpc.CallOptions.() -> zip.trev.trevrpc.CallOptions)",
            "collision.Names.Foo_Bar",
            "collision.Names.Foo__Bar",
        )
    }

    @Test
    fun `rejects normalized client alias collisions`() {
        val file =
            collisionFile(
                "api/normalized-erasure.proto",
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("Names")
                    .addMethod(
                        method("Foo_Bar", ".collision.Request", ".collision.Reply")
                            .setClientStreaming(true),
                    ).addMethod(
                        method("Foo__Bar", ".collision.OtherRequest", ".collision.Reply")
                            .setClientStreaming(true),
                    ).build(),
            )

        assertDeterministicCollision(
            request(file),
            "JVM method collision.generated.NamesClient.fooBar(kotlinx.coroutines.flow.Flow, kotlin.jvm.functions.Function1, Continuation)",
            "collision.Names.Foo_Bar",
            "collision.Names.Foo__Bar",
        )
    }

    @Test
    fun `imports Flow only for files with streaming methods`() {
        val streaming = generate(shapesRequest()).fileList.single().content
        assertTrue("import kotlinx.coroutines.flow.Flow" in streaming, streaming)

        val unaryOnly =
            generate(
                request(
                    collisionFile(
                        "api/unary.proto",
                        ServiceDescriptorProto
                            .newBuilder()
                            .setName("Plain")
                            .addMethod(method("Get", ".collision.Request", ".collision.Reply"))
                            .build(),
                    ),
                ),
            ).fileList.single().content
        assertFalse("kotlinx.coroutines" in unaryOnly, unaryOnly)
    }

    @Test
    fun `allows a method whose name ends in Response next to the plain one`() {
        val file =
            collisionFile(
                "api/response.proto",
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("Names")
                    .addMethod(method("Foo", ".collision.Request", ".collision.Reply"))
                    .addMethod(method("FooResponse", ".collision.Request", ".collision.Reply"))
                    .build(),
            )

        val response = generate(request(file))

        assertEquals("", response.error)
        val content = response.fileList.single().content
        assertTrue("public suspend fun foo(" in content, content)
        assertTrue("public suspend fun fooResponse(" in content, content)
    }

    @Test
    fun `rejects duplicate method constant stems across services`() {
        val file =
            collisionFile(
                "api/constants.proto",
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("A")
                    .addMethod(method("B_C", ".collision.Request", ".collision.Reply"))
                    .build(),
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("A_B")
                    .addMethod(method("C", ".collision.Request", ".collision.Reply"))
                    .build(),
            )

        assertDeterministicCollision(
            request(file),
            "val collision.generated.A_B_C_PATH",
            "collision.A.B_C",
            "collision.A_B.C",
        )
    }

    @Test
    fun `rejects generated service types that collide with protobuf Java types`() {
        val imported =
            FileDescriptorProto
                .newBuilder()
                .setName("api/types.proto")
                .setPackage("types")
                .setOptions(javaOptions())
                .addMessageType(message("GreeterClient"))
                .build()
        val target =
            collisionFile(
                "api/service.proto",
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("Greeter")
                    .addMethod(method("Call", ".collision.Request", ".collision.Reply"))
                    .build(),
            )

        assertDeterministicCollision(
            request(target, additionalFiles = listOf(imported)),
            "class collision.generated.GreeterClient",
            "collision.Greeter",
            "types.GreeterClient",
        )
    }

    @Test
    fun `preserves protoc Java message and nested identifiers exactly`() {
        val nested = message("outer_name").toBuilder().addNestedType(message("_nested_Name")).build()
        val file =
            FileDescriptorProto
                .newBuilder()
                .setName("api/names.proto")
                .setPackage("collision")
                .setOptions(javaOptions())
                .addMessageType(nested)
                .addMessageType(message("_leading_Name"))
                .addService(
                    ServiceDescriptorProto
                        .newBuilder()
                        .setName("Names")
                        .addMethod(method("Nested", ".collision.outer_name._nested_Name", ".collision._leading_Name")),
                ).build()

        val response = generate(request(file))

        assertEquals("", response.error)
        val content = response.fileList.single().content
        assertTrue(content.contains("collision.generated.outer_name._nested_Name"), content)
        assertTrue(content.contains("collision.generated._leading_Name"), content)
        assertFalse(content.contains("OuterName"), content)
        assertFalse(content.contains("NestedName"), content)
    }

    @Test
    fun `reserves descriptor outer class with java multiple files enabled`() {
        val file =
            collisionFile(
                "api/names_client.proto",
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("Names")
                    .addMethod(method("Call", ".collision.Request", ".collision.Reply"))
                    .build(),
            )

        assertDeterministicCollision(
            request(file),
            "class collision.generated.NamesClient",
            "collision.Names",
            "protobuf descriptor for file api/names_client.proto",
        )
    }

    @Test
    fun `rejects JVM file facade collisions with protobuf Java types`() {
        val fileName = "facade/collision.proto"
        val facadeName = "TrevRpcGenerated_b25e2788e91b89499ff67826209b03cebb02b7f8e31f9560d1aa93920ae386dc"
        val file =
            FileDescriptorProto
                .newBuilder()
                .setName(fileName)
                .setPackage("collision")
                .setOptions(
                    FileOptions
                        .newBuilder()
                        .setJavaPackage("collision.generated")
                        .setJavaOuterClassname(facadeName),
                ).addMessageType(message("Request"))
                .addMessageType(message("Reply"))
                .addService(
                    ServiceDescriptorProto
                        .newBuilder()
                        .setName("Api")
                        .addMethod(method("Call", ".collision.Request", ".collision.Reply")),
                ).build()

        assertDeterministicCollision(
            request(file),
            "class collision.generated.$facadeName",
            "protobuf descriptor for file $fileName",
            "protobuf file $fileName",
        )
    }

    @Test
    fun `assigns deterministic full path JVM file facades`() {
        val first =
            FileDescriptorProto
                .newBuilder()
                .setName("left/shared.proto")
                .setPackage("left")
                .setOptions(javaOptions().toBuilder().setJavaOuterClassname("LeftShared"))
                .addMessageType(message("LeftRequest"))
                .addMessageType(message("LeftReply"))
                .addService(
                    ServiceDescriptorProto
                        .newBuilder()
                        .setName("Left")
                        .addMethod(method("Call", ".left.LeftRequest", ".left.LeftReply")),
                ).build()
        val second =
            FileDescriptorProto
                .newBuilder()
                .setName("right/shared.proto")
                .setPackage("right")
                .setOptions(javaOptions().toBuilder().setJavaOuterClassname("RightShared"))
                .addMessageType(message("RightRequest"))
                .addMessageType(message("RightReply"))
                .addService(
                    ServiceDescriptorProto
                        .newBuilder()
                        .setName("Right")
                        .addMethod(method("Call", ".right.RightRequest", ".right.RightReply")),
                ).build()

        // Under one package's directory the two files would share a name, so give them their own.
        val request = request(first, second, parameter = "paths=source_relative")
        val response = generate(request)

        assertEquals("", response.error)
        val annotations = response.fileList.map { file -> file.content.lineSequence().first { "@file:JvmName" in it } }
        assertEquals(
            listOf(
                "@file:JvmName(\"TrevRpcGenerated_a09d84e63935036571c5b718c608f66f5f60ded6ecb4897f5900b8ce820872aa\")",
                "@file:JvmName(\"TrevRpcGenerated_7f74987fd15041d30f5b4a4d86f9d46e3fa5b17aa5962b287cf4cb603e7c441b\")",
            ),
            annotations,
        )
        assertEquals(
            annotations,
            generate(request).fileList.map {
                it.content.lineSequence().first { line ->
                    "@file:JvmName" in line
                }
            },
        )
    }

    @Test
    fun `rejects duplicate generated output names`() {
        val first =
            collisionFile(
                "api/same.proto",
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("First")
                    .addMethod(method("Call", ".collision.Request", ".collision.Reply"))
                    .build(),
                protoPackage = "collision",
                javaPackage = "first.generated",
            )
        val second =
            collisionFile(
                "api/same.rpc",
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("Second")
                    .addMethod(method("Call", ".other.Request", ".other.Reply"))
                    .build(),
                protoPackage = "other",
                javaPackage = "second.generated",
            )

        val request = request(first, second, parameter = "paths=source_relative")
        assertDeterministicCollision(
            request,
            "output file api/same.trevrpc.kt",
            "protobuf file api/same.proto",
            "protobuf file api/same.rpc",
        )
        assertFalse(generate(request).error.contains("paths=source_relative"))
    }

    @Test
    fun `writes each file under its Kotlin package's directory`() {
        val file =
            collisionFile(
                "cursor/v1/service.proto",
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("Cursor")
                    .addMethod(method("Call", ".cursor.v1.Request", ".cursor.v1.Reply"))
                    .build(),
                protoPackage = "cursor.v1",
                javaPackage = "zip.trev.template.stack.gen.cursor.v1",
            )

        val response = generate(request(file))
        assertEquals("", response.error)
        assertEquals("zip/trev/template/stack/gen/cursor/v1/service.trevrpc.kt", response.fileList.single().name)
        assertTrue(
            response.fileList
                .single()
                .content
                .contains("\npackage zip.trev.template.stack.gen.cursor.v1\n"),
        )

        val sourceRelative = generate(request(file, parameter = "paths=source_relative"))
        assertEquals("", sourceRelative.error)
        assertEquals("cursor/v1/service.trevrpc.kt", sourceRelative.fileList.single().name)
    }

    @Test
    fun `writes files without a package at the output root`() {
        val file =
            collisionFile(
                "api/root.proto",
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("Root")
                    .addMethod(method("Call", ".Request", ".Reply"))
                    .build(),
                protoPackage = "",
                javaPackage = "",
            )

        val response = generate(request(file))

        assertEquals("", response.error)
        assertEquals("root.trevrpc.kt", response.fileList.single().name)
    }

    @Test
    fun `rejects files of one package that share a name under its directory`() {
        fun shared(
            name: String,
            service: String,
        ): FileDescriptorProto =
            collisionFile(
                name,
                ServiceDescriptorProto
                    .newBuilder()
                    .setName(service)
                    .addMethod(method("Call", ".collision.Request", ".collision.Reply"))
                    .build(),
                javaPackage = "shared.generated",
            ).toBuilder()
                .setOptions(javaOptions("shared.generated").toBuilder().setJavaOuterClassname("${service}Descriptor"))
                .build()
        val left = shared("left/service.proto", "Left")
        val right = shared("right/service.proto", "Right")

        assertDeterministicCollision(
            request(left, right),
            "output file shared/generated/service.trevrpc.kt",
            "protobuf file left/service.proto",
            "protobuf file right/service.proto",
            "rename one of the files or pass paths=source_relative",
        )

        val sourceRelative = generate(request(left, right, parameter = "paths=source_relative"))
        assertEquals("", sourceRelative.error)
        assertEquals(
            listOf("left/service.trevrpc.kt", "right/service.trevrpc.kt"),
            sourceRelative.fileList.map(CodeGeneratorResponse.File::getName),
        )
    }

    @Test
    fun `rejects unknown paths options`() {
        val response = generate(CodeGeneratorRequest.newBuilder().setParameter("paths=module").build())

        assertEquals(
            "invalid trevrpc-kotlin paths \"module\"; expected \"import\" or \"source_relative\"",
            response.error,
        )
        assertTrue(response.fileList.isEmpty())
    }

    @Test
    fun `rejects cross file declarations sharing a Java package`() {
        val first =
            collisionFile(
                "api/first.proto",
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("FooBar")
                    .addMethod(method("Call", ".first.Request", ".first.Reply"))
                    .build(),
                protoPackage = "first",
            )
        val second =
            collisionFile(
                "api/second.proto",
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("Foo_Bar")
                    .addMethod(method("Call", ".second.Request", ".second.Reply"))
                    .build(),
                protoPackage = "second",
            )

        assertDeterministicCollision(
            request(first, second),
            "fun collision.generated.FooBarClient.call(collision.generated.Request, zip.trev.trevrpc.CallOptions.() -> zip.trev.trevrpc.CallOptions)",
            "first.FooBar",
            "second.Foo_Bar",
        )
    }

    @Test
    fun `documents methods the schema marks droppable or unreliable and leaves the others alone`() {
        val file =
            collisionFile(
                "api/tracker.proto",
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("Tracker")
                    .addMethod(method("Plain", ".collision.Request", ".collision.Reply").setClientStreaming(true))
                    .addMethod(
                        method("Upload", ".collision.Request", ".collision.Reply")
                            .setClientStreaming(true)
                            .setOptions(deliveryOptions(requests = DELIVERY_UNRELIABLE)),
                    ).addMethod(
                        method("Watch", ".collision.Request", ".collision.Reply")
                            .setServerStreaming(true)
                            .setOptions(deliveryOptions(responses = DELIVERY_UNRELIABLE)),
                    ).addMethod(
                        method("Track", ".collision.Request", ".collision.Reply")
                            .setClientStreaming(true)
                            .setServerStreaming(true)
                            .setOptions(deliveryOptions(requests = DELIVERY_UNRELIABLE, responses = DELIVERY_UNRELIABLE)),
                    ).addMethod(
                        method("Feed", ".collision.Request", ".collision.Reply")
                            .setClientStreaming(true)
                            .setServerStreaming(true)
                            .setOptions(deliveryOptions(requests = DELIVERY_DROPPABLE, responses = DELIVERY_UNRELIABLE)),
                    ).addMethod(
                        method("Drops", ".collision.Request", ".collision.Reply")
                            .setServerStreaming(true)
                            .setOptions(deliveryOptions(responses = DELIVERY_DROPPABLE)),
                    ).addMethod(
                        method("Off", ".collision.Request", ".collision.Reply")
                            .setClientStreaming(true)
                            .setOptions(deliveryOptions(requests = DELIVERY_UNSPECIFIED)),
                    ).addMethod(
                        // A value this generator does not know is reliable.
                        method("Future", ".collision.Request", ".collision.Reply")
                            .setClientStreaming(true)
                            .setOptions(deliveryOptions(requests = 99)),
                    ).build(),
            )

        val response = generate(request(file))

        assertEquals("", response.error)
        val content = response.fileList.single().content
        val docs = content.lines().filter { "The schema marks this method's" in it }
        // Upload, Watch, Track, Feed and Drops have one public function each, and each gets one KDoc block.
        assertEquals(5, docs.size, content)
        assertEquals(1, docs.count { "requests unreliable." in it && "responses" !in it })
        assertEquals(1, docs.count { "responses unreliable." in it && "requests" !in it })
        assertEquals(1, docs.count { "requests and responses unreliable." in it })
        assertEquals(1, docs.count { "requests droppable and responses unreliable." in it })
        assertEquals(1, docs.count { "responses droppable." in it && "requests" !in it })
        assertTrue(content.contains("Cronet has no"), content)
        // The KDoc sits directly above its function and never above the unmarked methods.
        val lines = content.lines()
        lines.forEachIndexed { index, line ->
            if (line.startsWith("    public ") && " fun " in line) {
                val documented = lines[index - 1] == "     */"
                val name = Regex("fun (\\w+)\\(").find(line)?.groupValues?.get(1)
                assertEquals(name !in setOf("plain", "off", "future"), documented, line)
            }
        }
    }

    @Test
    fun `rejects delivery on directions that do not stream`() {
        fun failure(
            options: MethodOptions,
            configure: (MethodDescriptorProto.Builder) -> Unit,
        ): String {
            val response =
                generate(
                    request(
                        collisionFile(
                            "api/misuse.proto",
                            ServiceDescriptorProto
                                .newBuilder()
                                .setName("Svc")
                                .addMethod(
                                    method("M", ".collision.Request", ".collision.Reply")
                                        .also(configure)
                                        .setOptions(options),
                                ).build(),
                        ),
                    ),
                )
            assertTrue(response.fileList.isEmpty())
            return response.error
        }

        val requestsError = "collision.Svc.M: request_delivery requires a client-streaming or bidirectional method"
        val responsesError = "collision.Svc.M: response_delivery requires a server-streaming or bidirectional method"
        listOf(DELIVERY_DROPPABLE, DELIVERY_UNRELIABLE).forEach { delivery ->
            val requests = deliveryOptions(requests = delivery)
            val responses = deliveryOptions(responses = delivery)
            assertEquals(requestsError, failure(requests) {})
            assertEquals(requestsError, failure(requests) { it.setServerStreaming(true) })
            assertEquals(responsesError, failure(responses) {})
            assertEquals(responsesError, failure(responses) { it.setClientStreaming(true) })
            assertEquals(requestsError, failure(deliveryOptions(requests = delivery, responses = delivery)) {})
        }
        // Reliable and unknown values are not a marking, so any method may carry them.
        listOf(DELIVERY_UNSPECIFIED, 99).forEach { delivery ->
            val unary =
                collisionFile(
                    "api/reliable.proto",
                    ServiceDescriptorProto
                        .newBuilder()
                        .setName("Svc")
                        .addMethod(
                            method("M", ".collision.Request", ".collision.Reply")
                                .setOptions(deliveryOptions(requests = delivery, responses = delivery)),
                        ).build(),
                )
            assertEquals("", generate(request(unary)).error)
        }
    }

    @Test
    fun `passes stream compression for streamed directions without redacted, droppable or unreliable messages`() {
        fun field(
            name: String,
            number: Int,
            type: String? = null,
            redacted: Boolean = false,
        ): FieldDescriptorProto =
            FieldDescriptorProto
                .newBuilder()
                .setName(name)
                .setNumber(number)
                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                .apply {
                    if (type ==
                        null
                    ) {
                        setType(FieldDescriptorProto.Type.TYPE_STRING)
                    } else {
                        setType(FieldDescriptorProto.Type.TYPE_MESSAGE).setTypeName(type)
                    }
                    if (redacted) setOptions(FieldOptions.newBuilder().setDebugRedact(true))
                }.build()

        fun compressed(
            name: String,
            input: String,
            output: String,
            requestDelivery: Int = DELIVERY_UNSPECIFIED,
        ) = method(name, input, output)
            .setClientStreaming(true)
            .setServerStreaming(true)
            .setOptions(deliveryOptions(requests = requestDelivery, compression = COMPRESSION_STREAM))

        val file =
            FileDescriptorProto
                .newBuilder()
                .setName("api/redact.proto")
                .setPackage("redact")
                .setOptions(javaOptions("redact.generated"))
                .addMessageType(DescriptorProto.newBuilder().setName("Plain").addField(field("text", 1)))
                .addMessageType(DescriptorProto.newBuilder().setName("Secret").addField(field("token", 1, redacted = true)))
                .addMessageType(DescriptorProto.newBuilder().setName("Wrapper").addField(field("inner", 1, ".redact.Secret")))
                // A recursive type without redacted fields still compresses.
                .addMessageType(DescriptorProto.newBuilder().setName("Node").addField(field("next", 1, ".redact.Node")))
                .addService(
                    ServiceDescriptorProto
                        .newBuilder()
                        .setName("Svc")
                        .addMethod(compressed("Both", ".redact.Plain", ".redact.Plain"))
                        .addMethod(compressed("Up", ".redact.Plain", ".redact.Plain").setServerStreaming(false))
                        .addMethod(compressed("Down", ".redact.Plain", ".redact.Plain").setClientStreaming(false))
                        .addMethod(compressed("SecretUp", ".redact.Wrapper", ".redact.Plain"))
                        .addMethod(compressed("Tree", ".redact.Node", ".redact.Node"))
                        .addMethod(compressed("Datagrams", ".redact.Plain", ".redact.Plain", requestDelivery = DELIVERY_UNRELIABLE))
                        .addMethod(compressed("Droppable", ".redact.Plain", ".redact.Plain", requestDelivery = DELIVERY_DROPPABLE))
                        .addMethod(compressed("Hidden", ".redact.Secret", ".redact.Wrapper"))
                        .addMethod(method("Off", ".redact.Plain", ".redact.Plain").setClientStreaming(true).setServerStreaming(true)),
                ).build()

        val response = generate(request(file))

        assertEquals("", response.error)
        val calls =
            response.fileList
                .single()
                .content
                .lines()
                .filter { "client." in it }
                .associate { line -> Regex("SVC_(\\w+)_PATH").find(line)!!.groupValues[1] to line }

        fun streams(method: String): String? = Regex("CompressStream\\.(\\w+)[,)]").find(calls.getValue(method))?.groupValues?.get(1)
        assertEquals("BOTH", streams("BOTH"))
        assertEquals("REQUESTS", streams("UP"))
        assertEquals("RESPONSES", streams("DOWN"))
        assertEquals("RESPONSES", streams("SECRET_UP"))
        assertEquals("BOTH", streams("TREE"))
        assertEquals("RESPONSES", streams("DATAGRAMS"))
        assertEquals(null, streams("HIDDEN"))
        assertEquals(null, streams("OFF"))
    }

    @Test
    fun `passes compression without a dictionary for message and stream compression without redacted messages`() {
        val redacted =
            FieldDescriptorProto
                .newBuilder()
                .setName("token")
                .setNumber(1)
                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL)
                .setType(FieldDescriptorProto.Type.TYPE_STRING)
                .setOptions(FieldOptions.newBuilder().setDebugRedact(true))
        val file =
            FileDescriptorProto
                .newBuilder()
                .setName("api/plain.proto")
                .setPackage("plain")
                .setOptions(javaOptions("plain.generated"))
                .addMessageType(DescriptorProto.newBuilder().setName("Report"))
                .addMessageType(DescriptorProto.newBuilder().setName("Secret").addField(redacted))
                .addService(
                    ServiceDescriptorProto
                        .newBuilder()
                        .setName("Svc")
                        .addMethod(
                            method("Get", ".plain.Report", ".plain.Report").setOptions(deliveryOptions(compression = COMPRESSION_MESSAGE)),
                        ).addMethod(
                            method(
                                "Login",
                                ".plain.Secret",
                                ".plain.Report",
                            ).setOptions(deliveryOptions(compression = COMPRESSION_MESSAGE)),
                        ).addMethod(
                            method("Stream", ".plain.Report", ".plain.Report")
                                .setServerStreaming(true)
                                .setOptions(deliveryOptions(compression = COMPRESSION_STREAM)),
                        ).addMethod(method("Off", ".plain.Report", ".plain.Report")),
                ).build()

        val response = generate(request(file))

        assertEquals("", response.error)
        val calls =
            response.fileList
                .single()
                .content
                .lines()
                .filter { "client." in it }
                .associate { line -> Regex("SVC_(\\w+)_PATH").find(line)!!.groupValues[1] to line }

        fun plain(method: String): String? =
            Regex("compressMessages = zip\\.trev\\.trevrpc\\.CompressMessages\\.(\\w+)\\)")
                .find(calls.getValue(method))
                ?.groupValues
                ?.get(1)
        assertEquals("BOTH", plain("GET"))
        assertEquals("RESPONSES", plain("LOGIN"))
        // COMPRESSION_STREAM includes COMPRESSION_MESSAGE, for the messages outside the stream context.
        assertEquals("BOTH", plain("STREAM"))
        assertTrue("CompressStream.RESPONSES, compressMessages" in calls.getValue("STREAM"), calls.getValue("STREAM"))
        assertEquals(null, plain("OFF"))
    }

    @Test
    fun `passes the schema priority under the client's and the call's options`() {
        val file =
            collisionFile(
                "api/priority.proto",
                ServiceDescriptorProto
                    .newBuilder()
                    .setName("Svc")
                    .addMethod(
                        method("Background", ".collision.Request", ".collision.Reply")
                            .setOptions(deliveryOptions(priority = 6 to false)),
                    ).addMethod(
                        method("Shared", ".collision.Request", ".collision.Reply")
                            .setServerStreaming(true)
                            .setOptions(deliveryOptions(priority = null to true)),
                    ).addMethod(method("Off", ".collision.Request", ".collision.Reply"))
                    .build(),
            )

        val response = generate(request(file))

        assertEquals("", response.error)
        val calls =
            response.fileList
                .single()
                .content
                .lines()
                .filter { "client." in it }
                .associate { line -> Regex("SVC_(\\w+)_PATH").find(line)!!.groupValues[1] to line }
        assertTrue(
            "defaultCallOptions.withDefaultPriority(zip.trev.trevrpc.Priority(urgency = 6, incremental = false)).options()" in
                calls.getValue("BACKGROUND"),
            calls.getValue("BACKGROUND"),
        )
        // An urgency left unset is 3.
        assertTrue(
            "defaultCallOptions.withDefaultPriority(zip.trev.trevrpc.Priority(urgency = 3, incremental = true)).options()" in
                calls.getValue("SHARED"),
            calls.getValue("SHARED"),
        )
        assertTrue("defaultCallOptions.options()" in calls.getValue("OFF"), calls.getValue("OFF"))
    }

    @Test
    fun `rejects a priority urgency above 7`() {
        val response =
            generate(
                request(
                    collisionFile(
                        "api/urgency.proto",
                        ServiceDescriptorProto
                            .newBuilder()
                            .setName("Svc")
                            .addMethod(
                                method("M", ".collision.Request", ".collision.Reply")
                                    .setOptions(deliveryOptions(priority = 8 to false)),
                            ).build(),
                    ),
                ),
            )
        assertTrue(response.fileList.isEmpty())
        assertEquals("collision.Svc.M: priority urgency 8 is above 7", response.error)
    }

    @Test
    fun `rejects stream compression on a unary method`() {
        val response =
            generate(
                request(
                    collisionFile(
                        "api/unary.proto",
                        ServiceDescriptorProto
                            .newBuilder()
                            .setName("Svc")
                            .addMethod(
                                method(
                                    "M",
                                    ".collision.Request",
                                    ".collision.Reply",
                                ).setOptions(deliveryOptions(compression = COMPRESSION_STREAM)),
                            ).build(),
                    ),
                ),
            )
        assertTrue(response.fileList.isEmpty())
        assertEquals("collision.Svc.M: COMPRESSION_STREAM requires a streaming method", response.error)
    }

    @Test
    fun `rejects an unknown compression`() {
        val response =
            generate(
                request(
                    collisionFile(
                        "api/unknown.proto",
                        ServiceDescriptorProto
                            .newBuilder()
                            .setName("Svc")
                            .addMethod(
                                method("M", ".collision.Request", ".collision.Reply")
                                    .setClientStreaming(true)
                                    .setOptions(deliveryOptions(compression = 7)),
                            ).build(),
                    ),
                ),
            )
        assertTrue(response.fileList.isEmpty())
        assertEquals("collision.Svc.M: unknown compression 7", response.error)
    }

    @Test
    fun `rejects a malformed trevrpc method option`() {
        val malformed =
            MethodOptions
                .newBuilder()
                .setUnknownFields(
                    UnknownFieldSet
                        .newBuilder()
                        .addField(
                            58247,
                            UnknownFieldSet.Field
                                .newBuilder()
                                .addLengthDelimited(ByteString.copyFrom(byteArrayOf(0x08)))
                                .build(),
                        ).build(),
                ).build()
        val response =
            generate(
                request(
                    collisionFile(
                        "api/malformed.proto",
                        ServiceDescriptorProto
                            .newBuilder()
                            .setName("Svc")
                            .addMethod(method("M", ".collision.Request", ".collision.Reply").setOptions(malformed))
                            .build(),
                    ),
                ),
            )
        assertTrue(response.error.contains("malformed (trevrpc.method) option"), response.error)
    }

    @Test
    fun `round trips the protoc plugin protocol`() {
        val input = shapesRequest().toByteArray()
        val output = ByteArrayOutputStream()

        runPlugin(ByteArrayInputStream(input), output)

        val response = CodeGeneratorResponse.parseFrom(output.toByteArray())
        assertEquals("", response.error)
        assertEquals(1, response.fileCount)
    }

    private fun assertDeterministicCollision(
        request: CodeGeneratorRequest,
        declaration: String,
        vararg symbols: String,
    ) {
        val expected = generate(request).error
        assertTrue(expected.contains(declaration), expected)
        symbols.forEach { symbol -> assertTrue(expected.contains(symbol), expected) }
        assertTrue(generate(request).fileList.isEmpty())
        assertEquals(expected, generate(reverseDescriptors(request)).error)
    }

    private fun reverseDescriptors(request: CodeGeneratorRequest): CodeGeneratorRequest {
        val files =
            request.protoFileList.reversed().map { file ->
                val services =
                    file.serviceList.reversed().map { service ->
                        service
                            .toBuilder()
                            .clearMethod()
                            .addAllMethod(service.methodList.reversed())
                            .build()
                    }
                file
                    .toBuilder()
                    .clearService()
                    .addAllService(services)
                    .build()
            }
        return request
            .toBuilder()
            .clearProtoFile()
            .addAllProtoFile(files)
            .build()
    }

    private fun request(
        first: FileDescriptorProto,
        second: FileDescriptorProto? = null,
        additionalFiles: List<FileDescriptorProto> = emptyList(),
        parameter: String = "",
    ): CodeGeneratorRequest {
        val generated = listOfNotNull(first, second)
        return CodeGeneratorRequest
            .newBuilder()
            .setParameter(parameter)
            .addAllFileToGenerate(generated.map(FileDescriptorProto::getName))
            .addAllProtoFile(additionalFiles + generated)
            .build()
    }

    private fun collisionFile(
        name: String,
        vararg services: ServiceDescriptorProto,
        protoPackage: String = "collision",
        javaPackage: String = "collision.generated",
    ): FileDescriptorProto =
        FileDescriptorProto
            .newBuilder()
            .setName(name)
            .setPackage(protoPackage)
            .setOptions(javaOptions(javaPackage))
            .addMessageType(message("Request"))
            .addMessageType(message("OtherRequest"))
            .addMessageType(message("Reply"))
            .addAllService(services.toList())
            .build()

    private fun javaOptions(javaPackage: String = "collision.generated"): FileOptions =
        FileOptions
            .newBuilder()
            .setJavaPackage(javaPackage)
            .setJavaMultipleFiles(true)
            .build()

    private fun golden(name: String): String =
        checkNotNull(javaClass.getResource("/golden/$name")) { "missing golden resource $name" }
            .readText()
            .trimEnd()

    private fun snapshot(content: String): String =
        content
            .lineSequence()
            .filter { line -> SNAPSHOT_MARKERS.any(line::contains) }
            .joinToString("\n")
            .trimEnd()

    private fun shapesRequest(): CodeGeneratorRequest {
        val file =
            FileDescriptorProto
                .newBuilder()
                .setName("api/greeter.proto")
                .setPackage("hello.v1")
                .setOptions(
                    FileOptions
                        .newBuilder()
                        .setJavaPackage("example.generated")
                        .setJavaMultipleFiles(true),
                ).addMessageType(
                    message("HelloRequest")
                        .toBuilder()
                        .addField(scalarField("name", 1, FieldDescriptorProto.Type.TYPE_STRING))
                        .addField(
                            scalarField("ids", 2, FieldDescriptorProto.Type.TYPE_INT32, FieldDescriptorProto.Label.LABEL_REPEATED),
                        ),
                ).addMessageType(message("HelloReply"))
                .addService(
                    ServiceDescriptorProto
                        .newBuilder()
                        .setName("Greeter")
                        .addMethod(method("SayHello", ".hello.v1.HelloRequest", ".hello.v1.HelloReply"))
                        .addMethod(
                            method("LotsOfReplies", ".hello.v1.HelloRequest", ".hello.v1.HelloReply")
                                .setServerStreaming(true),
                        ).addMethod(
                            method("LotsOfGreetings", ".hello.v1.HelloRequest", ".hello.v1.HelloReply")
                                .setClientStreaming(true),
                        ).addMethod(
                            method("BidiHello", ".hello.v1.HelloRequest", ".hello.v1.HelloReply")
                                .setClientStreaming(true)
                                .setServerStreaming(true),
                        ),
                ).build()
        return CodeGeneratorRequest
            .newBuilder()
            .addFileToGenerate(file.name)
            .addProtoFile(file)
            .build()
    }

    private fun collisionsRequest(): CodeGeneratorRequest {
        val imported =
            FileDescriptorProto
                .newBuilder()
                .setName("shared/common.proto")
                .setPackage("shared")
                .setOptions(
                    FileOptions
                        .newBuilder()
                        .setJavaPackage("shared.when")
                        .setJavaMultipleFiles(true),
                ).addMessageType(message("Result"))
                .build()
        val envelope =
            message("Envelope")
                .toBuilder()
                .addNestedType(message("Result"))
                .build()
        val target =
            FileDescriptorProto
                .newBuilder()
                .setName("api/collision.proto")
                .setPackage("api")
                .setOptions(
                    FileOptions
                        .newBuilder()
                        .setJavaPackage("example.class")
                        .setJavaOuterClassname("ApiTypes"),
                ).addDependency(imported.name)
                .addMessageType(envelope)
                .addMessageType(message("Result"))
                .addService(
                    ServiceDescriptorProto
                        .newBuilder()
                        .setName("When")
                        .addMethod(method("When", ".shared.Result", ".api.Envelope.Result"))
                        .addMethod(method("Nested", ".api.Result", ".shared.Result")),
                ).build()
        return CodeGeneratorRequest
            .newBuilder()
            .setParameter("runtime_package=custom.rpc,file_suffix=.rpc.kt")
            .addFileToGenerate(target.name)
            .addProtoFile(imported)
            .addProtoFile(target)
            .build()
    }

    /** MethodOptions as protoc hands them to a plugin: `(trevrpc.method)` is an unknown length-delimited field 58247. */
    private fun deliveryOptions(
        requests: Int = DELIVERY_UNSPECIFIED,
        responses: Int = DELIVERY_UNSPECIFIED,
        compression: Int = 0,
        priority: Pair<Int?, Boolean>? = null,
    ): MethodOptions {
        val bytes = ByteArrayOutputStream()
        val out = CodedOutputStream.newInstance(bytes)
        if (requests != DELIVERY_UNSPECIFIED) out.writeEnum(7, requests)
        if (responses != DELIVERY_UNSPECIFIED) out.writeEnum(8, responses)
        if (compression != 0) out.writeEnum(5, compression)
        if (priority != null) {
            val nested = ByteArrayOutputStream()
            val priorityOut = CodedOutputStream.newInstance(nested)
            priority.first?.let { priorityOut.writeUInt32(1, it) }
            if (priority.second) priorityOut.writeBool(2, true)
            priorityOut.flush()
            out.writeByteArray(6, nested.toByteArray())
        }
        out.flush()
        return MethodOptions
            .newBuilder()
            .setUnknownFields(
                UnknownFieldSet
                    .newBuilder()
                    .addField(
                        58247,
                        UnknownFieldSet.Field
                            .newBuilder()
                            .addLengthDelimited(ByteString.copyFrom(bytes.toByteArray()))
                            .build(),
                    ).build(),
            ).build()
    }

    private fun message(name: String): DescriptorProto = DescriptorProto.newBuilder().setName(name).build()

    private fun scalarField(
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

    private fun method(
        name: String,
        input: String,
        output: String,
    ): MethodDescriptorProto.Builder =
        MethodDescriptorProto
            .newBuilder()
            .setName(name)
            .setInputType(input)
            .setOutputType(output)

    private companion object {
        /** `trevrpc.Compression` values. */
        const val COMPRESSION_MESSAGE = 1
        const val COMPRESSION_STREAM = 2
        const val DELIVERY_UNSPECIFIED = 0
        const val DELIVERY_DROPPABLE = 1
        const val DELIVERY_UNRELIABLE = 2

        val SNAPSHOT_MARKERS =
            listOf(
                "package ",
                "MessageCodec<",
                "protobufCodec(",
                "messageType = ",
                "wireTypes = ",
                "parse = ",
                "invalidArgument(",
                "const val ",
                "suspend fun ",
                " fun ",
                "class ",
                "Call(",
                "Flow<",
                "client.",
                "options: ",
            )
    }
}

class GeneratedCodeCompilationTest {
    /**
     * Generates every schema with protoc, then compiles all of them and their fixtures in one javac
     * and one kotlinc run: the compilers' start-up dominates this suite, so one compilation instead
     * of one per schema saves most of its time. Each schema keeps its own protoc request and output
     * directory, so a failure names the schema it comes from.
     */
    @Test
    fun `protoc generated clients for every schema compile against core and protobuf-java`(
        @TempDir temp: Path,
    ) {
        compileSchemas(temp, schemas(), lite = false)

        val compat = temp.resolve("kotlin/compat")
        val leftFacade =
            compat
                .resolve("left/shared.trevrpc.kt")
                .readText()
                .lineSequence()
                .first { "@file:JvmName" in it }
        val rightFacade =
            compat
                .resolve("right/shared.trevrpc.kt")
                .readText()
                .lineSequence()
                .first { "@file:JvmName" in it }
        assertTrue(leftFacade.startsWith("@file:JvmName(\"TrevRpcGenerated_"), leftFacade)
        assertTrue(rightFacade.startsWith("@file:JvmName(\"TrevRpcGenerated_"), rightFacade)
        assertFalse(leftFacade == rightFacade)

        // GeneratorTest covers the documentation and compression arguments with options it encodes
        // itself; these checks are the ones that tie them to the field numbers and enum values protoc
        // encodes from the real trevrpc/options.proto.
        // By default, each client lands in the directory where protoc's Java plugin puts its package.
        val deliveryPackage = "generator/compat/delivery"
        assertTrue(temp.resolve("java/delivery/$deliveryPackage/Position.java").isRegularFile())
        val generated = temp.resolve("kotlin/delivery/$deliveryPackage/delivery.trevrpc.kt").readText()
        val lines = generated.lines()

        fun documented(function: String): Boolean {
            val index = lines.indexOfFirst { it.startsWith("    public ") && it.contains("fun $function(") }
            check(index > 0) { "missing $function in\n$generated" }
            return lines[index - 1] == "     */" && lines[index - 3].contains("Cronet has no")
        }
        listOf("upload", "watch", "track", "feed").forEach { assertTrue(documented(it), it) }
        listOf("lookup", "plain", "compressed").forEach { assertFalse(documented(it), it) }
        assertTrue(
            lines.any {
                "TRACKER_COMPRESSED_PATH" in it && "CompressStream.BOTH, compressMessages = zip.trev.trevrpc.CompressMessages.BOTH)" in it
            },
            generated,
        )
    }

    /** The same schemas and fixtures compile with Java generated for protobuf-javalite and against it alone. */
    @Test
    fun `protoc generated clients for every schema compile against core and protobuf-javalite`(
        @TempDir temp: Path,
    ) {
        compileSchemas(temp, schemas(), lite = true)
    }

    /**
     * The tags a generated codec accepts are those protobuf-java's descriptors give for each field:
     * the wire type of its type, and also the length-delimited one when it is packable. protobuf-java
     * resolves the features of editions files, so a message field with the delimited encoding is a
     * group to it, and a map field is never one.
     */
    @Test
    fun `generated wire types match protobuf-java descriptors`(
        @TempDir temp: Path,
    ) {
        val testProtos = testProtoRoot()
        for (protoFile in listOf("wiretypes/wire_types.proto", "wiretypes/editions_2023.proto", "wiretypes/editions_2024.proto")) {
            val descriptorSet = temp.resolve("${protoFile.substringAfterLast('/')}.binpb")
            runCommand(
                listOf("protoc", "--proto_path=$testProtos", "--descriptor_set_out=$descriptorSet", protoFile),
                testProtos,
                "schema $protoFile",
            )
            val file =
                DescriptorProtos.FileDescriptorSet
                    .parseFrom(Files.readAllBytes(descriptorSet))
                    .fileList
                    .single()
            val message = Descriptors.FileDescriptor.buildFrom(file, emptyArray()).findMessageTypeByName("Everything")
            val expected =
                message.fields
                    .flatMap { field ->
                        listOfNotNull(
                            protobufTag(field.number, field.liteType.wireType),
                            protobufTag(field.number, WireFormat.WIRETYPE_LENGTH_DELIMITED)
                                .takeIf { field.isRepeated && field.isPackable },
                        )
                    }.sorted()
            check(expected.any { it < 0 } && message.fields.any { it.isPackable }) { "$protoFile lost its edge cases" }
            check(message.fields.any { it.liteType == WireFormat.FieldType.GROUP }) { "$protoFile has no group" }

            val response =
                generate(
                    CodeGeneratorRequest
                        .newBuilder()
                        .addFileToGenerate(file.name)
                        .addProtoFile(file)
                        .build(),
                )
            assertEquals("", response.error, protoFile)
            val tags =
                response.fileList
                    .single()
                    .content
                    .lines()
                    .single { "wireTypes = " in it }
                    .substringAfter("ProtobufWireTypes(")
                    .substringBefore(")")
                    .split(", ")
                    .map(String::toInt)
            assertEquals(expected, tags, protoFile)
        }
    }

    private fun schemas(): List<Schema> {
        val interop = Path.of(checkNotNull(System.getProperty("trevrpc.interop.proto")))
        check(interop.isRegularFile()) { "Interop schema not found at $interop" }
        val testProtos = testProtoRoot()
        return listOf(
            // The four-shape Echo client of the interop suite.
            Schema(
                "interop",
                interop.parent,
                listOf(interop.fileName.toString()),
                mapOf("CompileFixture.kt" to COMPILE_FIXTURE),
            ),
            // Adversarial names, file facades and legal overloads.
            Schema(
                "compat",
                testProtos.resolve("compat"),
                listOf(
                    "naming/single_file.proto",
                    "naming/multiple_files.proto",
                    "naming/_mixed_CASE_file.proto",
                    "naming/custom_extension.rpc",
                    "naming/trailing_hash#.proto",
                    "left/shared.proto",
                    "right/shared.proto",
                    "overloads.proto",
                ),
                mapOf(
                    "NamingFixture.kt" to NAMING_FIXTURE,
                    "DerivedFixture.kt" to DERIVED_FIXTURE,
                    "SharedFixture.kt" to SHARED_FIXTURE,
                    "OverloadsFixture.kt" to OVERLOADS_FIXTURE,
                ),
                // left/shared.proto and right/shared.proto share a Java package, so they need their
                // own directories.
                parameter = "paths=source_relative",
            ),
            // `(trevrpc.method)` options as protoc encodes them from trevrpc/options.proto.
            Schema(
                "delivery",
                testProtos,
                listOf("delivery/delivery.proto", "trevrpc/options.proto"),
                mapOf("DeliveryFixture.kt" to DELIVERY_FIXTURE),
                extraProtoRoots = listOf(optionsProtoRoot()),
            ),
            // Every kind of field, for the codecs' wire types.
            Schema(
                "wiretypes",
                testProtos,
                listOf("wiretypes/wire_types.proto", "wiretypes/editions_2023.proto", "wiretypes/editions_2024.proto"),
                emptyMap(),
            ),
            // Editions 2023 and 2024, whose Java classes protoc names and nests by other rules than
            // proto2's and proto3's.
            Schema(
                "editions",
                testProtos,
                listOf(
                    "editions/nested_2023.proto",
                    "editions/multiple_2023.proto",
                    "editions/flat_2024.proto",
                    "editions/mixed_2024.proto",
                    "editions/named_proto.proto",
                    "editions/outer_2024.proto",
                ),
                mapOf("EditionsFixture.kt" to EDITIONS_FIXTURE),
            ),
        )
    }

    /**
     * One schema to generate: [protoFiles] relative to [protoRoot], and the Kotlin [fixtures] that
     * use what they generate. [name] is the schema's output directory and how failures name it.
     */
    private class Schema(
        val name: String,
        val protoRoot: Path,
        val protoFiles: List<String>,
        val fixtures: Map<String, String>,
        val extraProtoRoots: List<Path> = emptyList(),
        val parameter: String = "",
    )

    private fun optionsProtoRoot(): Path {
        val root = Path.of(checkNotNull(System.getProperty("trevrpc.options.proto.root")))
        check(root.resolve("trevrpc/options.proto").isRegularFile()) { "trevrpc/options.proto not found under $root" }
        return root
    }

    private fun testProtoRoot(): Path {
        val fixturePath = "trevrpc-kotlin/protoc-gen-trevrpc-kotlin/src/test/proto"
        return generateSequence(Path.of(System.getProperty("user.dir")).toAbsolutePath(), Path::getParent)
            .map { it.resolve(fixturePath) }
            .firstOrNull {
                it
                    .resolve(
                        "compat/overloads.proto",
                    ).isRegularFile() && it.resolve("delivery/delivery.proto").isRegularFile()
            }
            ?: error("generator fixtures not found from ${System.getProperty("user.dir")}")
    }

    /**
     * Generates and compiles [schemas]. With [lite], protoc generates Java for protobuf-javalite and
     * both compilers see protobuf-javalite in place of protobuf-java.
     */
    private fun compileSchemas(
        temp: Path,
        schemas: List<Schema>,
        lite: Boolean,
    ) {
        val javaSources = temp.resolve("java")
        val kotlinSources = temp.resolve("kotlin")
        val plugin = Path.of(checkNotNull(System.getProperty("trevrpc.kotlin.plugin")))
        for (schema in schemas) {
            val javaOut = javaSources.resolve(schema.name).createDirectories()
            val kotlinOut = kotlinSources.resolve(schema.name).createDirectories()
            runCommand(
                listOf("protoc", "--proto_path=${schema.protoRoot}") +
                    schema.extraProtoRoots.map { "--proto_path=$it" } +
                    listOf(
                        "--java_out=${if (lite) "lite:" else ""}$javaOut",
                        "--plugin=protoc-gen-trevrpc-kotlin=$plugin",
                        "--trevrpc-kotlin_out=${if (schema.parameter.isEmpty()) "" else "${schema.parameter}:"}$kotlinOut",
                    ) + schema.protoFiles,
                schema.protoRoot,
                "schema ${schema.name}",
            )
            schema.fixtures.forEach { (name, content) -> kotlinOut.resolve(name).toFile().writeText(content) }
        }

        // Every source lives under its schema's directory, so the paths a compiler reports name the
        // schemas that broke.
        fun failing(diagnostics: String): String =
            schemas
                .filter { schema ->
                    listOf(javaSources, kotlinSources).any { "${it.resolve(schema.name)}${File.separator}" in diagnostics }
                }.joinToString { it.name }
                .ifEmpty { "no schema in particular" }

        val classpath = if (lite) liteClasspath() else System.getProperty("java.class.path")
        val javaClasses = temp.resolve("java-classes").createDirectories()
        compileJava(sourceFiles(javaSources, "java"), javaClasses, classpath, ::failing)
        val kotlinClasses = temp.resolve("kotlin-classes").createDirectories()
        compileKotlin(
            sourceFiles(kotlinSources, "kt"),
            kotlinClasses,
            "$javaClasses${File.pathSeparator}$classpath",
            ::failing,
        )
    }

    /** The test classpath with protobuf-javalite in place of protobuf-java, which the generator uses. */
    private fun liteClasspath(): String {
        val lite = File(checkNotNull(System.getProperty("trevrpc.protobuf.lite")))
        check(lite.isFile) { "protobuf-javalite not found at $lite" }
        val entries = System.getProperty("java.class.path").split(File.pathSeparator)
        val full = entries.filter { File(it).name.startsWith("protobuf-java-") }
        check(full.size == 1) { "expected one protobuf-java on the test classpath, found $full" }
        return (entries - full.toSet() + lite.path).joinToString(File.pathSeparator)
    }

    private fun runCommand(
        command: List<String>,
        directory: Path,
        subject: String,
    ) {
        val process =
            ProcessBuilder(command)
                .directory(directory.toFile())
                .redirectErrorStream(true)
                .start()
        val output = process.inputStream.bufferedReader().readText()
        val status = process.waitFor()
        check(status == 0) { "command failed for $subject ($status): ${command.joinToString(" ")}\n$output" }
    }

    private fun sourceFiles(
        root: Path,
        extension: String,
    ): List<Path> =
        Files.walk(root).use { paths ->
            paths.filter { it.isRegularFile() && it.extension == extension }.toList()
        }

    private fun compileJava(
        sources: List<Path>,
        destination: Path,
        classpath: String,
        failing: (String) -> String,
    ) {
        val errors = ByteArrayOutputStream()
        val arguments =
            listOf("--release", "21", "-classpath", classpath, "-d", destination.toString()) +
                sources.map(Path::toString)
        val status = ToolProvider.getSystemJavaCompiler().run(null, null, errors, *arguments.toTypedArray())
        val diagnostics = errors.toString(Charsets.UTF_8)
        check(status == 0) { "javac failed for ${failing(diagnostics)}:\n$diagnostics" }
    }

    private fun compileKotlin(
        sources: List<Path>,
        destination: Path,
        classpath: String,
        failing: (String) -> String,
    ) {
        val errors = ByteArrayOutputStream()
        val compiler = K2JVMCompiler()
        val arguments =
            compiler.createArguments().apply {
                freeArgs = sources.map(Path::toString)
                this.destination = destination.toString()
                this.classpath = classpath
                jvmTarget = "21"
                languageVersion = checkNotNull(System.getProperty("trevrpc.kotlin.minimum"))
                apiVersion = languageVersion
                noStdlib = true
                noReflect = true
                allWarningsAsErrors = true
            }
        val status =
            compiler.exec(
                PrintingMessageCollector(PrintStream(errors), MessageRenderer.PLAIN_FULL_PATHS, true),
                Services.EMPTY,
                arguments,
            )
        val diagnostics = errors.toString(Charsets.UTF_8)
        assertEquals(ExitCode.OK, status) { "kotlinc failed for ${failing(diagnostics)}:\n$diagnostics" }
    }

    private companion object {
        val DELIVERY_FIXTURE =
            """
            package generator.compat.delivery

            import kotlinx.coroutines.flow.Flow

            @Suppress("UNUSED_VARIABLE")
            private suspend fun typeCheck(client: TrackerClient, position: Position, positions: Flow<Position>) {
                // Droppable and unreliable methods keep the ordinary client shapes.
                val track: Flow<Position> = client.track(positions)
                val watch: Flow<Position> = client.watch(position)
                val upload: Position = client.upload(positions)
                val feed: Flow<Position> = client.feed(positions)
                val compressed: Flow<Position> = client.compressed(positions)
                // A call's own priority overrides the schema's.
                val background: Position = client.background(positions) { copy(priority = zip.trev.trevrpc.Priority(urgency = 1)) }
                val interactive: Position = client.interactive(position)
            }
            """.trimIndent()

        val COMPILE_FIXTURE =
            """
            package trevrpc.interop.v1

            import kotlinx.coroutines.flow.Flow
            import kotlin.time.Duration.Companion.seconds
            import zip.trev.trevrpc.Metadata

            private typealias Request = Interop.EchoRequest
            private typealias Reply = Interop.EchoResponse

            @Suppress("UNUSED_VARIABLE")
            private suspend fun typeCheck(client: EchoClient, request: Request, requests: Flow<Request>) {
                var trailers: Metadata = Metadata.EMPTY
                val unary: Reply = client.unary(request)
                val configured: Reply =
                    client.unary(request) { copy(timeout = 5.seconds, onResponseMetadata = { trailers = it }) }
                val server: Flow<Reply> = client.serverStream(request)
                val clientCollected: Reply = client.clientStream(requests)
                val bidi: Flow<Reply> = client.bidi(requests) { copy(onResponseHeaders = {}) }
            }
            """.trimIndent()

        // One file per package, as the generated clients are: the Java types differ in where protoc
        // puts them, which is what each fixture names.
        val EDITIONS_FIXTURE =
            """
            @file:Suppress("unused")

            package generator.editions

            import generator.editions.flat2024.Flat2024Client
            import generator.editions.flat2024.Flat2024Proto
            import generator.editions.flat2024.Line
            import generator.editions.flat2024.Point
            import generator.editions.mixed2024.Loose
            import generator.editions.mixed2024.Mixed2024Proto
            import generator.editions.mixed2024.MixedClient
            import generator.editions.multiple2023.Branch
            import generator.editions.multiple2023.Leaf
            import generator.editions.multiple2023.Multiple2023Client
            import generator.editions.multiple2023.Multiple2023OuterClass
            import generator.editions.named.NamedClient
            import generator.editions.named.NamedProtoProto
            import generator.editions.nested2023.Nested2023ApiClient
            import generator.editions.nested2023.Nested2023OuterClass
            import generator.editions.outer.ExplicitOuter
            import generator.editions.outer.Gamma
            import generator.editions.outer.OuterClient

            // Edition 2023 without java_multiple_files: nested in the outer class, whose name has
            // OuterClass after it because a nested type has the file's name.
            private suspend fun nested2023(client: Nested2023ApiClient, holder: Nested2023OuterClass.Holder): Nested2023OuterClass.Holder.Nested2023 =
                client.get(holder)

            // Edition 2023 with java_multiple_files: classes of the package, and the outer class has
            // OuterClass after the name of the service.
            private suspend fun multiple2023(client: Multiple2023Client, branch: Branch): Leaf {
                Multiple2023OuterClass.registerAllExtensions(com.google.protobuf.ExtensionRegistryLite.newInstance())
                return client.get(branch)
            }

            // Edition 2024: classes of the package, and an outer class named after the file with Proto.
            private suspend fun flat2024(client: Flat2024Client, line: Line): Point {
                Flat2024Proto.registerAllExtensions(com.google.protobuf.ExtensionRegistryLite.newInstance())
                return client.get(line)
            }

            private suspend fun flat2024Nested(client: Flat2024Client, line: Line): Line = client.meta(line.meta)

            // Edition 2024 with a type that nests in the outer class and one that doesn't.
            private suspend fun mixed2024(client: MixedClient, nested: Mixed2024Proto.Nested, loose: Loose): Mixed2024Proto.Nested.Inner {
                client.get(nested)
                return client.inner(loose)
            }

            // The outer class of a file whose name ends in _proto has Proto twice.
            private suspend fun named(client: NamedClient, alpha: NamedProtoProto.Alpha): NamedProtoProto.Alpha = client.get(alpha)

            // java_outer_classname takes the place of the default, and the other types stay classes of the package.
            private suspend fun outer(client: OuterClient, beta: ExplicitOuter.Beta): Gamma = client.get(beta)
            """.trimIndent()

        val NAMING_FIXTURE =
            """
            package generator.compat

            @Suppress("unused")
            private fun preserveNames(
                singleNested: SingleFileTypes.snake_name._nested_Name,
                singleLeading: SingleFileTypes._leading_Name,
                mixed: SingleFileTypes.mixedCASE_name,
                multipleNested: multi_snake_name._nested_Mixed,
                multipleLeading: _multi_leading,
            ) = listOf(singleNested, singleLeading, mixed, multipleNested, multipleLeading)
            """.trimIndent()

        val DERIVED_FIXTURE =
            """
            package generator.compat.derived

            @Suppress("unused")
            private fun derivedOuterNames(
                request: MixedCASEFile.raw_message_name,
                response: MixedCASEFile._raw_Output,
                customExtension: CustomExtensionRpc.custom_request,
                trailingHash: TrailingHash_.hash_request,
            ) = listOf(request, response, customExtension, trailingHash)
            """.trimIndent()

        val SHARED_FIXTURE =
            """
            package generator.compat.shared

            @Suppress("unused")
            private fun distinctClients(left: LeftApiClient, right: RightApiClient) = left to right
            """.trimIndent()

        val OVERLOADS_FIXTURE =
            """
            package generator.compat.overloads

            @Suppress("unused")
            private suspend fun typeCheckOverloads(
                client: LegalOverloadsClient,
                first: FirstRequest,
                second: SecondRequest,
            ) {
                val firstReply: Reply = client.fooBar(first)
                val secondReply: Reply = client.fooBar(second)
                val firstMethod: String = LEGAL_OVERLOADS_FOO_BAR_PATH
                val secondMethod: String = LEGAL_OVERLOADS_FOO__BAR_PATH
            }
            """.trimIndent()
    }
}
