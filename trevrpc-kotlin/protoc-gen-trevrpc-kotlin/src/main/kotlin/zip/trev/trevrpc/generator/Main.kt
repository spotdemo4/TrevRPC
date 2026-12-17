// The trevrpc-cli-test check runs this plugin through the trevrpc code generator on the protos of
// cli/tests/kotlin, against cli/tests/kotlin/expected: a change to its output needs those files too.
package zip.trev.trevrpc.generator

import com.google.protobuf.ByteString
import com.google.protobuf.DescriptorProtos.DescriptorProto
import com.google.protobuf.DescriptorProtos.Edition
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto
import com.google.protobuf.DescriptorProtos.FeatureSet
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto
import com.google.protobuf.DescriptorProtos.FileDescriptorProto
import com.google.protobuf.DescriptorProtos.MethodDescriptorProto
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto
import com.google.protobuf.InvalidProtocolBufferException
import com.google.protobuf.UnknownFieldSet
import com.google.protobuf.WireFormat
import com.google.protobuf.compiler.PluginProtos.CodeGeneratorRequest
import com.google.protobuf.compiler.PluginProtos.CodeGeneratorResponse
import java.io.InputStream
import java.io.OutputStream
import java.security.MessageDigest
import kotlin.system.exitProcess

private const val DEFAULT_RUNTIME_PACKAGE = "zip.trev.trevrpc"
private const val DEFAULT_FILE_SUFFIX = ".trevrpc.kt"
private const val HEX_DIGITS = "0123456789abcdef"

/** Extension number of `(trevrpc.method)` on `google.protobuf.MethodOptions`, from trevrpc/options.proto. */
private const val METHOD_OPTION_FIELD = 58247
private const val COMPRESSION_FIELD = 5
private const val PRIORITY_FIELD = 6
private const val REQUEST_DELIVERY_FIELD = 7
private const val RESPONSE_DELIVERY_FIELD = 8
private const val EARLY_DATA_FIELD = 9

/** `trevrpc.Priority` fields, and its urgency when it sets none. */
private const val PRIORITY_URGENCY_FIELD = 1
private const val PRIORITY_INCREMENTAL_FIELD = 2
private const val DEFAULT_URGENCY = 3L
private const val MAX_URGENCY = 7L

/** `trevrpc.Compression` values; `COMPRESSION_UNSPECIFIED` is 0. */
private const val COMPRESSION_MESSAGE = 1L
private const val COMPRESSION_STREAM = 2L

private const val PLUGIN_NAME = "protoc-gen-trevrpc-kotlin"

public fun main(args: Array<String>) {
    // The trevrpc CLI runs `--version` to check the plugin against the version a project pins.
    if (args.firstOrNull() == "--version") {
        println("$PLUGIN_NAME ${pluginVersion()}")
        return
    }
    try {
        runPlugin(System.`in`, System.out)
    } catch (error: Throwable) {
        System.err.println("$PLUGIN_NAME: ${error.message ?: error.javaClass.name}")
        exitProcess(1)
    }
}

/**
 * The release the plugin was built from: the `Implementation-Version` of its JAR's manifest, or
 * `(devel)` when it runs from classes outside one.
 */
internal fun pluginVersion(): String = PluginVersion::class.java.`package`?.implementationVersion ?: "(devel)"

private object PluginVersion

internal fun runPlugin(
    input: InputStream,
    output: OutputStream,
) {
    generate(CodeGeneratorRequest.parseFrom(input)).writeTo(output)
}

internal fun generate(request: CodeGeneratorRequest): CodeGeneratorResponse {
    val options =
        try {
            PluginOptions.parse(request.parameter)
        } catch (error: IllegalArgumentException) {
            return responseBuilder().setError(error.message.orEmpty()).build()
        }

    val filesToGenerate = request.fileToGenerateList.toSet()
    val types =
        try {
            request.protoFileList.forEach(::requireSupportedEdition)
            TypeIndex(request.protoFileList).also { validateDeclarations(request, filesToGenerate, it, options) }
        } catch (error: GeneratorException) {
            return responseBuilder().setError(error.message.orEmpty()).build()
        }
    val response = responseBuilder()

    for (file in request.protoFileList) {
        if (file.name !in filesToGenerate || file.serviceCount == 0) continue
        try {
            response.addFile(
                CodeGeneratorResponse.File
                    .newBuilder()
                    .setName(outputFileName(file, options))
                    .setContent(generateFile(file, types, options))
                    .build(),
            )
        } catch (error: GeneratorException) {
            return responseBuilder().setError(error.message.orEmpty()).build()
        }
    }
    return response.build()
}

/** The editions the plugin supports, which protoc and `trevrpc` check each file against. */
private val MINIMUM_EDITION = Edition.EDITION_PROTO2
private val MAXIMUM_EDITION = Edition.EDITION_2024

private fun responseBuilder(): CodeGeneratorResponse.Builder =
    CodeGeneratorResponse
        .newBuilder()
        .setSupportedFeatures(
            (
                CodeGeneratorResponse.Feature.FEATURE_PROTO3_OPTIONAL_VALUE or
                    CodeGeneratorResponse.Feature.FEATURE_SUPPORTS_EDITIONS_VALUE
            ).toLong(),
        ).setMinimumEdition(MINIMUM_EDITION.number)
        .setMaximumEdition(MAXIMUM_EDITION.number)

private data class PluginOptions(
    val runtimePackage: String = DEFAULT_RUNTIME_PACKAGE,
    val fileSuffix: String = DEFAULT_FILE_SUFFIX,
    val paths: OutputPaths = OutputPaths.IMPORT,
) {
    companion object {
        fun parse(parameter: String): PluginOptions {
            var options = PluginOptions()
            if (parameter.isEmpty()) return options
            for (entry in parameter.split(',').filter(String::isNotEmpty)) {
                val separator = entry.indexOf('=')
                require(separator >= 0) {
                    "invalid trevrpc-kotlin option ${entry.quote()}; expected key=value"
                }
                val key = entry.substring(0, separator)
                val value = entry.substring(separator + 1)
                options =
                    when (key) {
                        "runtime_package" -> {
                            require(value.isNotEmpty()) { "runtime_package must not be empty" }
                            options.copy(runtimePackage = value)
                        }

                        "file_suffix" -> {
                            options.copy(fileSuffix = value)
                        }

                        "paths" -> {
                            val paths =
                                OutputPaths.entries.firstOrNull { it.option == value }
                                    ?: throw IllegalArgumentException(
                                        "invalid trevrpc-kotlin paths ${value.quote()}; expected " +
                                            OutputPaths.entries.joinToString(" or ") { it.option.quote() },
                                    )
                            options.copy(paths = paths)
                        }

                        else -> {
                            throw IllegalArgumentException("unknown trevrpc-kotlin option ${key.quote()}")
                        }
                    }
            }
            return options
        }
    }
}

/** Where each output file goes, named like protoc-gen-go's `paths` option. */
private enum class OutputPaths(
    val option: String,
) {
    /** Under the directory of the file's Kotlin package, where protoc's Java plugin writes its messages. */
    IMPORT("import"),

    /** Beside the proto file's path, whatever its package. */
    SOURCE_RELATIVE("source_relative"),
}

private data class TypeRef(
    val protoName: String,
    val kotlinType: String,
)

/** A message type with the file that declares it, whose features its fields inherit. */
private class IndexedMessage(
    val descriptor: DescriptorProto,
    val file: FileDescriptorProto,
)

private class TypeIndex(
    files: List<FileDescriptorProto>,
) {
    private val messages = mutableMapOf<String, TypeRef>()
    private val descriptors = mutableMapOf<String, IndexedMessage>()
    private val redacted = mutableMapOf<String, Boolean>()

    init {
        for (file in files) {
            for (message in file.messageTypeList) {
                // Whether a top-level message is a class of the file's outer class is the message's own feature.
                indexMessage(file, emptyList(), emptyList(), javaTypePrefix(file, message.options.features), message)
            }
        }
    }

    fun resolve(
        currentFile: FileDescriptorProto,
        protoName: String,
    ): TypeRef {
        val absoluteName =
            if (protoName.startsWith('.')) {
                protoName
            } else {
                fullProtoName(currentFile.`package`, listOf(protoName))
            }
        return messages[absoluteName]
            ?: throw GeneratorException("unknown protobuf message type ${absoluteName.quote()}")
    }

    /**
     * The tags the fields of [type] may arrive with, sorted as signed Ints: each field's number with
     * the wire type of its declared type (a group's, for a message field with the delimited encoding),
     * and also with the length-delimited wire type when the field is a repeated scalar, which may be
     * packed, whatever the file's syntax or edition says about packing. Extensions are not listed, so
     * they are not checked.
     */
    fun wireTags(type: TypeRef): List<Int> {
        val message = checkNotNull(descriptors[type.protoName]) { "missing descriptor for ${type.protoName}" }
        return message.descriptor.fieldList
            .flatMap { field ->
                val wireType = if (isDelimited(field, message.file)) WireFormat.WIRETYPE_START_GROUP else wireType(field)
                val packable = field.label == FieldDescriptorProto.Label.LABEL_REPEATED && wireType in PACKABLE_WIRE_TYPES
                listOfNotNull(
                    protobufTag(field.number, wireType),
                    protobufTag(field.number, WireFormat.WIRETYPE_LENGTH_DELIMITED).takeIf { packable },
                )
            }.distinct()
            .sorted()
    }

    /**
     * Whether [field], declared as a message, travels as a group: its resolved `message_encoding`
     * feature is `DELIMITED`, which is the field's own, else its file's, as the feature targets only
     * fields and files, so no message in between sets it. A map field is the exception: its entries
     * are length-prefixed whatever the feature says, as protoc's Java generator writes them. (A proto2
     * group has the group type, which [wireType] maps to the group's wire type.)
     */
    private fun isDelimited(
        field: FieldDescriptorProto,
        file: FileDescriptorProto,
    ): Boolean {
        if (field.type != FieldDescriptorProto.Type.TYPE_MESSAGE) return false
        if (descriptors[field.typeName]?.descriptor?.options?.mapEntry == true) return false
        val encoding =
            listOf(field.options.features, file.options.features)
                .firstOrNull(FeatureSet::hasMessageEncoding)
                ?.messageEncoding
        return encoding == FeatureSet.MessageEncoding.DELIMITED
    }

    /**
     * Whether messages of [type] contain a field marked `debug_redact`, directly or in a message
     * they contain, so that stream compression must leave them out. Recursive types are walked once.
     */
    fun hasRedactedField(type: TypeRef): Boolean = hasRedactedField(type.protoName, mutableSetOf())

    private fun hasRedactedField(
        protoName: String,
        visiting: MutableSet<String>,
    ): Boolean {
        redacted[protoName]?.let { return it }
        val message = descriptors[protoName]?.descriptor ?: return false
        if (!visiting.add(protoName)) return false
        val result =
            message.fieldList.any { field ->
                field.options.debugRedact || (field.typeName.isNotEmpty() && hasRedactedField(field.typeName, visiting))
            }
        visiting.remove(protoName)
        // A type on a cycle is decided by its outermost visit; only that result is cached.
        if (visiting.isEmpty() || result) redacted[protoName] = result
        return result
    }

    private fun indexMessage(
        file: FileDescriptorProto,
        protoParents: List<String>,
        javaParents: List<String>,
        javaPrefix: List<String>,
        message: DescriptorProto,
    ) {
        val protoParts = protoParents + message.name
        val javaParts = javaParents + message.name
        val protoName = fullProtoName(file.`package`, protoParts)
        messages[protoName] = TypeRef(protoName, (javaPrefix + javaParts).joinToString(".", transform = ::kotlinIdent))
        descriptors[protoName] = IndexedMessage(message, file)
        for (nested in message.nestedTypeList) {
            indexMessage(file, protoParts, javaParts, javaPrefix, nested)
        }
    }
}

/** The tag protobuf encodes a field with; field numbers from 2^28 up wrap to negative Ints. */
internal fun protobufTag(
    fieldNumber: Int,
    wireType: Int,
): Int = (fieldNumber shl 3) or wireType

/** The wire types of scalars that a repeated field may pack. */
private val PACKABLE_WIRE_TYPES = setOf(WireFormat.WIRETYPE_VARINT, WireFormat.WIRETYPE_FIXED64, WireFormat.WIRETYPE_FIXED32)

/**
 * The wire type of [field]'s declared type. A message field whose type says nothing else is length
 * prefixed; one with the delimited encoding is a group, which [TypeIndex.wireTags] takes into account.
 */
private fun wireType(field: FieldDescriptorProto): Int =
    when (field.type) {
        FieldDescriptorProto.Type.TYPE_INT32,
        FieldDescriptorProto.Type.TYPE_INT64,
        FieldDescriptorProto.Type.TYPE_UINT32,
        FieldDescriptorProto.Type.TYPE_UINT64,
        FieldDescriptorProto.Type.TYPE_SINT32,
        FieldDescriptorProto.Type.TYPE_SINT64,
        FieldDescriptorProto.Type.TYPE_BOOL,
        FieldDescriptorProto.Type.TYPE_ENUM,
        -> WireFormat.WIRETYPE_VARINT

        FieldDescriptorProto.Type.TYPE_FIXED64,
        FieldDescriptorProto.Type.TYPE_SFIXED64,
        FieldDescriptorProto.Type.TYPE_DOUBLE,
        -> WireFormat.WIRETYPE_FIXED64

        FieldDescriptorProto.Type.TYPE_FIXED32,
        FieldDescriptorProto.Type.TYPE_SFIXED32,
        FieldDescriptorProto.Type.TYPE_FLOAT,
        -> WireFormat.WIRETYPE_FIXED32

        FieldDescriptorProto.Type.TYPE_STRING,
        FieldDescriptorProto.Type.TYPE_BYTES,
        FieldDescriptorProto.Type.TYPE_MESSAGE,
        -> WireFormat.WIRETYPE_LENGTH_DELIMITED

        FieldDescriptorProto.Type.TYPE_GROUP -> WireFormat.WIRETYPE_START_GROUP

        null -> throw GeneratorException("field ${field.name.quote()} has no type")
    }

private data class DeclarationReservation(
    val key: String,
    val declaration: String,
    val symbol: String,
)

private fun validateDeclarations(
    request: CodeGeneratorRequest,
    filesToGenerate: Set<String>,
    types: TypeIndex,
    options: PluginOptions,
) {
    val reservations = mutableListOf<DeclarationReservation>()

    fun reserve(
        key: String,
        declaration: String,
        symbol: String,
    ) {
        reservations += DeclarationReservation(key, declaration, symbol)
    }

    for (file in request.protoFileList) {
        val packageName = javaPackage(file)
        val renderedPackage = packageName.split('.').filter(String::isNotEmpty).joinToString(".", transform = ::kotlinIdent)
        val packagePrefix = renderedPackage.takeIf(String::isNotEmpty)?.plus('.') ?: ""
        val outerClass = javaOuterClassName(file)
        reserve(
            "type:$packageName:$outerClass",
            "class $packagePrefix${kotlinIdent(outerClass)}",
            "protobuf descriptor for file ${file.name}",
        )
        // The top-level types that are classes of the Java package, not of the outer class.
        file.messageTypeList.filterNot { nestsInFileClass(file, it.options.features) }.forEach { message ->
            reserveJavaType(reservations, packageName, packagePrefix, message, protoSymbol(file, message.name))
        }
        file.enumTypeList.filterNot { nestsInFileClass(file, it.options.features) }.forEach { enum ->
            reserveJavaType(reservations, packageName, packagePrefix, enum, protoSymbol(file, enum.name))
        }

        if (file.name !in filesToGenerate || file.serviceCount == 0) continue
        val outputName = outputFileName(file, options)
        reserve("output:$outputName", "output file $outputName", "protobuf file ${file.name}")
        val fileFacade = kotlinFileFacadeName(file.name)
        reserve(
            "type:$packageName:$fileFacade",
            "JVM file facade $packagePrefix$fileFacade",
            "protobuf file ${file.name}",
        )

        for (descriptor in file.serviceList) {
            val service = describeService(file, descriptor, types)
            val serviceSymbol = service.fullProtoName
            reserveType(packageName, packagePrefix, service.clientName, serviceSymbol, reservations)

            for (method in service.methods) {
                val methodSymbol = "$serviceSymbol.${method.protoName}"
                reserveProperty(
                    packageName,
                    packagePrefix,
                    method.pathConstant(service),
                    methodSymbol,
                    reservations,
                )
                reserveMethodFamily(packageName, options.runtimePackage, service, method, methodSymbol, reservations)
            }
        }
    }

    val conflict =
        reservations
            .groupBy(DeclarationReservation::key)
            .toSortedMap()
            .values
            .asSequence()
            .map { entries -> entries.distinctBy { it.symbol }.sortedBy { it.symbol } }
            .firstOrNull { entries -> entries.size > 1 }
    if (conflict != null) {
        val first = conflict[0]
        val second = conflict[1]
        // Two proto files of one package in different directories share a name only under the
        // package's directory, so the layout of paths=source_relative tells them apart.
        val hint =
            if (first.key.startsWith("output:") && options.paths == OutputPaths.IMPORT) {
                "; rename one of the files or pass paths=source_relative"
            } else {
                ""
            }
        throw GeneratorException(
            "generated Kotlin declaration ${first.declaration.quote()} conflicts between protobuf symbols " +
                "${first.symbol.quote()} and ${second.symbol.quote()}$hint",
        )
    }
}

private fun reserveJavaType(
    reservations: MutableList<DeclarationReservation>,
    packageName: String,
    packagePrefix: String,
    descriptor: DescriptorProto,
    symbol: String,
) {
    val name = descriptor.name
    reservations +=
        DeclarationReservation(
            "type:$packageName:$name",
            "class $packagePrefix${kotlinIdent(name)}",
            symbol,
        )
}

private fun reserveJavaType(
    reservations: MutableList<DeclarationReservation>,
    packageName: String,
    packagePrefix: String,
    descriptor: EnumDescriptorProto,
    symbol: String,
) {
    val name = descriptor.name
    reservations +=
        DeclarationReservation(
            "type:$packageName:$name",
            "class $packagePrefix${kotlinIdent(name)}",
            symbol,
        )
}

private fun reserveType(
    packageName: String,
    packagePrefix: String,
    name: String,
    symbol: String,
    reservations: MutableList<DeclarationReservation>,
) {
    reservations +=
        DeclarationReservation(
            "type:$packageName:$name",
            "class $packagePrefix${kotlinIdent(name)}",
            symbol,
        )
}

private fun reserveProperty(
    packageName: String,
    packagePrefix: String,
    name: String,
    symbol: String,
    reservations: MutableList<DeclarationReservation>,
) {
    reservations +=
        DeclarationReservation(
            "property:$packageName:$name",
            "val $packagePrefix${kotlinIdent(name)}",
            symbol,
        )
}

private fun reserveMethodFamily(
    packageName: String,
    runtimePackage: String,
    service: Service,
    method: Method,
    symbol: String,
    reservations: MutableList<DeclarationReservation>,
) {
    val renderedPackage = packageName.split('.').filter(String::isNotEmpty).joinToString(".", transform = ::kotlinIdent)
    val clientOwner = listOf(renderedPackage, kotlinIdent(service.clientName)).filter(String::isNotEmpty).joinToString(".")
    val callOptions = "$runtimePackage.CallOptions"
    val configure = "$callOptions.() -> $callOptions"
    val flowType = "kotlinx.coroutines.flow.Flow"
    val configureErased = "kotlin.jvm.functions.Function1"

    val (parameters, erased) =
        if (method.clientStreaming) {
            listOf("$flowType<${method.input.kotlinType}>", configure) to listOf(flowType, configureErased)
        } else {
            listOf(method.input.kotlinType, configure) to listOf(method.input.kotlinType, configureErased)
        }
    // Unary and client-streaming calls suspend for their response; the others return a flow.
    val isSuspend = !method.serverStreaming
    reserveMember(reservations, clientOwner, method.name, parameters, erased, isSuspend, true, symbol)
}

private fun reserveMember(
    reservations: MutableList<DeclarationReservation>,
    owner: String,
    name: String,
    sourceParameters: List<String>,
    erasedParameters: List<String>,
    isSuspend: Boolean,
    hasDefaultParameters: Boolean,
    symbol: String,
) {
    val renderedName = kotlinIdent(name)
    val sourceSignature = sourceParameters.joinToString(",")
    val erasedJvmParameters = erasedParameters + if (isSuspend) listOf("Continuation") else emptyList()
    reservations +=
        DeclarationReservation(
            "member-0-source:$owner:$name:$sourceSignature",
            "fun $owner.$renderedName(${sourceParameters.joinToString(", ")})",
            symbol,
        )
    reservations +=
        DeclarationReservation(
            "member-1-jvm:$owner:$name:${erasedJvmParameters.joinToString(",")}",
            "JVM method $owner.$renderedName(${erasedJvmParameters.joinToString(", ")})",
            symbol,
        )
    if (hasDefaultParameters) {
        val bridgeParameters = erasedJvmParameters + listOf("Int", "Object")
        reservations +=
            DeclarationReservation(
                "member-2-default-jvm:$owner:${name}\$default:${bridgeParameters.joinToString(",")}",
                "JVM default bridge $owner.$renderedName\$default(${bridgeParameters.joinToString(", ")})",
                symbol = symbol,
            )
    }
}

private fun protoSymbol(
    file: FileDescriptorProto,
    name: String,
): String = listOf(file.`package`, name).filter(String::isNotEmpty).joinToString(".")

private data class Method(
    val name: String,
    val constantName: String,
    val protoName: String,
    val input: TypeRef,
    val output: TypeRef,
    val clientStreaming: Boolean,
    val serverStreaming: Boolean,
    val options: TrevRpcMethodOptions,
    /** The streamed directions that use stream compression. */
    val compressRequests: Boolean,
    val compressResponses: Boolean,
    /** The directions whose messages may be compressed without a dictionary. */
    val compressPlainRequests: Boolean,
    val compressPlainResponses: Boolean,
) {
    val kotlinName: String
        get() = kotlinIdent(name)

    /** The wire method path `/package.Service/Method`. */
    fun path(service: Service): String = "/${service.fullProtoName}/$protoName"

    fun pathConstant(service: Service): String = "${service.constantPrefix}_${constantName}_PATH"
}

private data class Service(
    val name: String,
    val clientName: String,
    val constantPrefix: String,
    val fullProtoName: String,
    val methods: List<Method>,
)

private fun generateFile(
    file: FileDescriptorProto,
    types: TypeIndex,
    options: PluginOptions,
): String {
    val runtime = options.runtimePackage.split('.').joinToString(".", transform = ::kotlinIdent)
    val services = file.serviceList.map { describeService(file, it, types) }
    val codecs = linkedMapOf<String, TypeRef>()
    for (service in services) {
        for (method in service.methods) {
            codecs.putIfAbsent(method.input.protoName, method.input)
            codecs.putIfAbsent(method.output.protoName, method.output)
        }
    }
    val codecNames = codecs.keys.withIndex().associate { (index, name) -> name to "trevrpcCodec$index" }
    return buildString {
        appendLine("// Code generated by protoc-gen-trevrpc-kotlin. DO NOT EDIT.")
        appendLine("@file:JvmName(${kotlinFileFacadeName(file.name).quote()})")
        if (javaPackage(file).isNotEmpty()) {
            appendLine()
            appendLine("package ${javaPackage(file).split('.').joinToString(".", transform = ::kotlinIdent)}")
        }
        appendLine()
        // Only streaming methods take or return a Flow.
        if (services.any { service -> service.methods.any { it.clientStreaming || it.serverStreaming } }) {
            appendLine("import kotlinx.coroutines.flow.Flow")
            appendLine()
        }
        codecs.values.forEach { type -> generateCodec(runtime, type, types.wireTags(type), checkNotNull(codecNames[type.protoName])) }
        services.forEachIndexed { index, service ->
            if (index > 0) appendLine()
            generateService(runtime, service, codecNames)
        }
    }
}

/**
 * The codec of one message type. It takes the field tags the generator computed instead of the
 * message's descriptor, which protobuf-javalite messages lack, so the same code serves both runtimes.
 */
private fun StringBuilder.generateCodec(
    runtime: String,
    type: TypeRef,
    wireTags: List<Int>,
    name: String,
) {
    appendLine("private val $name: $runtime.MessageCodec<${type.kotlinType}> =")
    appendLine("    $runtime.protobufCodec(")
    // The full protobuf name picks the type's compression dictionary.
    appendLine("        messageType = ${type.protoName.removePrefix(".").quote()},")
    appendLine("        wireTypes = $runtime.ProtobufWireTypes(${wireTags.joinToString(", ")}),")
    appendLine("        parse = ${type.kotlinType}::parseFrom,")
    appendLine("    )")
    appendLine()
}

private fun describeService(
    file: FileDescriptorProto,
    descriptor: ServiceDescriptorProto,
    types: TypeIndex,
): Service {
    val typeName = javaClassName(descriptor.name)
    val fullProtoName = listOf(file.`package`, descriptor.name).filter(String::isNotEmpty).joinToString(".")
    val methods = descriptor.methodList.map { method -> describeMethod(file, fullProtoName, method, types) }
    return Service(
        name = typeName,
        clientName = "${typeName}Client",
        constantPrefix = screamingSnake(descriptor.name),
        fullProtoName = fullProtoName,
        methods = methods,
    )
}

private fun describeMethod(
    file: FileDescriptorProto,
    serviceName: String,
    descriptor: MethodDescriptorProto,
    types: TypeIndex,
): Method {
    val options = readMethodOptions(descriptor)
    if (options.requestDelivery != Delivery.RELIABLE && !descriptor.clientStreaming) {
        throw GeneratorException(
            "$serviceName.${descriptor.name}: request_delivery requires a client-streaming or bidirectional method",
        )
    }
    if (options.responseDelivery != Delivery.RELIABLE && !descriptor.serverStreaming) {
        throw GeneratorException(
            "$serviceName.${descriptor.name}: response_delivery requires a server-streaming or bidirectional method",
        )
    }
    // COMPRESSION_STREAM includes COMPRESSION_MESSAGE, for the messages outside the stream.
    val (compressStream, compressPlain) =
        when (options.compression) {
            0L -> false to false
            COMPRESSION_MESSAGE -> false to true
            COMPRESSION_STREAM -> true to true
            else -> throw GeneratorException("$serviceName.${descriptor.name}: unknown compression ${options.compression}")
        }
    if (compressStream && !descriptor.clientStreaming && !descriptor.serverStreaming) {
        throw GeneratorException("$serviceName.${descriptor.name}: COMPRESSION_STREAM requires a streaming method")
    }
    options.priority?.let { priority ->
        if (priority.urgency > MAX_URGENCY) {
            throw GeneratorException("$serviceName.${descriptor.name}: priority urgency ${priority.urgency} is above $MAX_URGENCY")
        }
    }
    if (options.earlyData && descriptor.clientStreaming) {
        throw GeneratorException("$serviceName.${descriptor.name}: early_data requires a unary or server-streaming method")
    }
    val input = types.resolve(file, descriptor.inputType)
    val output = types.resolve(file, descriptor.outputType)
    // Stream compression leaves out directions that are droppable or unreliable (their messages are
    // meant for message streams and datagrams, which never use the context) and types with redacted
    // fields. Compression without a
    // dictionary leaves out only types with redacted fields.
    return Method(
        name = lowerCamel(descriptor.name),
        constantName = screamingSnake(descriptor.name),
        protoName = descriptor.name,
        input = input,
        output = output,
        clientStreaming = descriptor.clientStreaming,
        serverStreaming = descriptor.serverStreaming,
        options = options,
        compressRequests =
            compressStream && descriptor.clientStreaming && options.requestDelivery == Delivery.RELIABLE && !types.hasRedactedField(input),
        compressResponses =
            compressStream && descriptor.serverStreaming && options.responseDelivery == Delivery.RELIABLE &&
                !types.hasRedactedField(
                    output,
                ),
        compressPlainRequests = compressPlain && !types.hasRedactedField(input),
        compressPlainResponses = compressPlain && !types.hasRedactedField(output),
    )
}

/** `trevrpc.Delivery`: how the messages of a streamed direction travel. A value this generator does not know is reliable. */
private enum class Delivery(
    val value: Long,
    val schemaName: String,
) {
    RELIABLE(0, "reliable"),
    DROPPABLE(1, "droppable"),
    UNRELIABLE(2, "unreliable"),
    ;

    companion object {
        fun fromValue(value: Long): Delivery = entries.firstOrNull { it.value == value } ?: RELIABLE
    }
}

/**
 * The `(trevrpc.method)` option of a method: how its streamed directions are delivered, its
 * `trevrpc.Compression` value, its default priority, if it sets one, and whether it takes early
 * data, which the generator only checks: Cronet manages 0-RTT itself.
 */
private data class TrevRpcMethodOptions(
    val requestDelivery: Delivery = Delivery.RELIABLE,
    val responseDelivery: Delivery = Delivery.RELIABLE,
    val compression: Long = 0,
    val priority: MethodPriority? = null,
    val earlyData: Boolean = false,
) {
    val anyDelivery: Boolean
        get() = requestDelivery != Delivery.RELIABLE || responseDelivery != Delivery.RELIABLE
}

/**
 * Reads `(trevrpc.method)` from the unknown fields of `MethodOptions`: the generator's descriptors
 * carry no extension registry, so protoc's extension bytes stay as raw fields, and decoding the
 * fields by hand avoids shipping generated option classes. Repeated occurrences merge, as protobuf
 * message fields do: the last value of each field wins, and priorities merge field by field.
 */
private fun readMethodOptions(descriptor: MethodDescriptorProto): TrevRpcMethodOptions {
    val field = descriptor.options.unknownFields.getField(METHOD_OPTION_FIELD)
    var result = TrevRpcMethodOptions()
    for (encoded in field.lengthDelimitedList) {
        val fields =
            try {
                UnknownFieldSet.parseFrom(encoded)
            } catch (error: InvalidProtocolBufferException) {
                throw GeneratorException("${descriptor.name}: malformed (trevrpc.method) option: ${error.message}")
            }
        result =
            TrevRpcMethodOptions(
                requestDelivery =
                    fields
                        .getField(REQUEST_DELIVERY_FIELD)
                        .varintList
                        .lastOrNull()
                        ?.let(Delivery::fromValue) ?: result.requestDelivery,
                responseDelivery =
                    fields
                        .getField(RESPONSE_DELIVERY_FIELD)
                        .varintList
                        .lastOrNull()
                        ?.let(Delivery::fromValue) ?: result.responseDelivery,
                compression = fields.getField(COMPRESSION_FIELD).varintList.lastOrNull() ?: result.compression,
                priority =
                    fields.getField(PRIORITY_FIELD).lengthDelimitedList.fold(result.priority) { previous, priority ->
                        readPriority(descriptor, priority, previous)
                    },
                earlyData =
                    fields
                        .getField(EARLY_DATA_FIELD)
                        .varintList
                        .lastOrNull()
                        ?.let { it != 0L } ?: result.earlyData,
            )
    }
    return result
}

/** A method's `trevrpc.Priority`, its urgency 3 when it sets none. */
private data class MethodPriority(
    val urgency: Long,
    val incremental: Boolean,
)

/** A `trevrpc.Priority` message, merged over [previous] as protobuf merges a repeated message field. */
private fun readPriority(
    descriptor: MethodDescriptorProto,
    encoded: ByteString,
    previous: MethodPriority?,
): MethodPriority {
    val fields =
        try {
            UnknownFieldSet.parseFrom(encoded)
        } catch (error: InvalidProtocolBufferException) {
            throw GeneratorException("${descriptor.name}: malformed (trevrpc.method) priority: ${error.message}")
        }
    val base = previous ?: MethodPriority(DEFAULT_URGENCY, false)
    return MethodPriority(
        urgency = fields.getField(PRIORITY_URGENCY_FIELD).varintList.lastOrNull() ?: base.urgency,
        incremental =
            fields
                .getField(PRIORITY_INCREMENTAL_FIELD)
                .varintList
                .lastOrNull()
                ?.let { it != 0L } ?: base.incremental,
    )
}

private fun StringBuilder.generateService(
    runtime: String,
    service: Service,
    codecNames: Map<String, String>,
) {
    for (method in service.methods) {
        appendLine(
            "public const val ${method.pathConstant(service)}: String = ${method.path(service).quote()}",
        )
    }
    appendLine()
    generateClient(runtime, service, codecNames)
}

private fun StringBuilder.generateClient(
    runtime: String,
    service: Service,
    codecNames: Map<String, String>,
) {
    appendLine("public class ${kotlinIdent(service.clientName)}(")
    appendLine("    transport: $runtime.RpcTransport,")
    appendLine("    public val defaultCallOptions: $runtime.CallOptions = $runtime.CallOptions(),")
    appendLine(") {")
    appendLine("    private val client: $runtime.Client = $runtime.Client(transport)")
    appendLine()
    for (method in service.methods) {
        generateClientMethod(runtime, service, method, codecNames)
    }
    appendLine("}")
}

private fun StringBuilder.generateClientMethod(
    runtime: String,
    service: Service,
    method: Method,
    codecNames: Map<String, String>,
) {
    val pathConstant = method.pathConstant(service)
    val inputCodec = checkNotNull(codecNames[method.input.protoName])
    val outputCodec = checkNotNull(codecNames[method.output.protoName])
    val input = method.input.kotlinType
    val output = method.output.kotlinType
    // The schema's priority applies under the client's defaults and the call's options.
    val defaults =
        method.options.priority?.let {
            "defaultCallOptions.withDefaultPriority($runtime.Priority(urgency = ${it.urgency}, incremental = ${it.incremental}))"
        } ?: "defaultCallOptions"
    val (signature, call) =
        when {
            method.clientStreaming && method.serverStreaming -> {
                "public fun ${method.kotlinName}(\n        requests: Flow<$input>," to
                    "): Flow<$output> =\n        client.bidirectionalStreaming($pathConstant, requests, $inputCodec, $outputCodec, $defaults.options())"
            }

            method.clientStreaming -> {
                "public suspend fun ${method.kotlinName}(\n        requests: Flow<$input>," to
                    "): $output =\n        client.clientStreaming($pathConstant, requests, $inputCodec, $outputCodec, $defaults.options())"
            }

            method.serverStreaming -> {
                "public fun ${method.kotlinName}(\n        request: $input," to
                    "): Flow<$output> =\n        client.serverStreaming($pathConstant, request, $inputCodec, $outputCodec, $defaults.options())"
            }

            else -> {
                "public suspend fun ${method.kotlinName}(\n        request: $input," to
                    "): $output =\n        client.unary($pathConstant, request, $inputCodec, $outputCodec, $defaults.options())"
            }
        }
    val compressStream = directions(method.compressRequests, method.compressResponses)
    val compressPlain = directions(method.compressPlainRequests, method.compressPlainResponses)
    // The method's compression goes after the options, as the runtime's last arguments.
    val compression =
        listOfNotNull(
            compressStream?.let { "$runtime.CompressStream.$it" },
            compressPlain?.let { "compressMessages = $runtime.CompressMessages.$it" },
        )
    val start = length
    appendLine("    $signature")
    appendLine("        options: $runtime.CallOptions.() -> $runtime.CallOptions = { this },")
    appendLine(if (compression.isEmpty()) "    $call" else "    ${call.removeSuffix(")")}, ${compression.joinToString(", ")})")
    if (method.options.anyDelivery) documentDelivery(method, start)
    appendLine()
}

/** The `CompressStream` or `CompressMessages` constant of the directions that compress, or null. */
private fun directions(
    requests: Boolean,
    responses: Boolean,
): String? =
    when {
        requests && responses -> "BOTH"
        requests -> "REQUESTS"
        responses -> "RESPONSES"
        else -> null
    }

/**
 * Inserts a KDoc block before each public function generated since [start]. The schema marks the
 * method's messages droppable or unreliable, but Cronet exposes no datagrams and no unidirectional
 * streams, so every message travels reliably and in order on the call's stream.
 */
private fun StringBuilder.documentDelivery(
    method: Method,
    start: Int,
) {
    val requests = method.options.requestDelivery
    val responses = method.options.responseDelivery
    val marking =
        when {
            requests != Delivery.RELIABLE && requests == responses -> {
                "requests and responses ${requests.schemaName}"
            }

            else -> {
                listOfNotNull(
                    "requests ${requests.schemaName}".takeIf { requests != Delivery.RELIABLE },
                    "responses ${responses.schemaName}".takeIf { responses != Delivery.RELIABLE },
                ).joinToString(" and ")
            }
        }
    val generated = substring(start)
    setLength(start)
    for (line in generated.lineSequence()) {
        if (line.startsWith("    public suspend fun ") || line.startsWith("    public fun ")) {
            appendLine("    /**")
            appendLine("     * The schema marks this method's $marking. Cronet has no datagrams and no")
            appendLine("     * unidirectional streams, so this client delivers every message reliably and in order on the call's stream.")
            appendLine("     */")
        }
        append(line).append('\n')
    }
    setLength(length - 1)
}

/**
 * The edition of [file]: that it declares, or its syntax's for a proto2 or proto3 file. A file of
 * an edition protobuf-java doesn't know has none, which no edition the plugin supports matches.
 */
private fun fileEdition(file: FileDescriptorProto): Edition =
    when {
        file.hasEdition() -> file.edition
        file.syntax == "editions" -> Edition.EDITION_UNKNOWN
        file.syntax == "proto3" -> Edition.EDITION_PROTO3
        else -> Edition.EDITION_PROTO2
    }

/** Whether [file] is of edition 2024 or later, which protoc's Java generator names and nests differently. */
private fun isEdition2024(file: FileDescriptorProto): Boolean = fileEdition(file).number >= Edition.EDITION_2024.number

/** Rejects a file whose edition the generator doesn't know the Java and wire rules of. */
private fun requireSupportedEdition(file: FileDescriptorProto) {
    val edition = fileEdition(file)
    if (edition.number < MINIMUM_EDITION.number || edition.number > MAXIMUM_EDITION.number) {
        throw GeneratorException(
            "protobuf file ${file.name.quote()} uses edition ${edition.name.removePrefix("EDITION_")}, which " +
                "trevrpc-kotlin does not support; it supports ${MINIMUM_EDITION.name.removePrefix("EDITION_")} to " +
                MAXIMUM_EDITION.name.removePrefix("EDITION_"),
        )
    }
}

/** The package and outer class of the Java class of a top-level type of [file] whose own features are [features]. */
private fun javaTypePrefix(
    file: FileDescriptorProto,
    features: FeatureSet,
): List<String> {
    val prefix = javaPackage(file).split('.').filter(String::isNotEmpty)
    return if (nestsInFileClass(file, features)) prefix + javaOuterClassName(file) else prefix
}

/** Extension number of `(pb.java)`, protoc's `pb.JavaFeatures`, on `google.protobuf.FeatureSet`. */
private const val JAVA_FEATURES_FIELD = 1001
private const val NEST_IN_FILE_CLASS_FIELD = 5

/** `pb.JavaFeatures.NestInFileClass` values; 0 is unknown. */
private const val NEST_IN_FILE_CLASS_NO = 1L
private const val NEST_IN_FILE_CLASS_YES = 2L

/** Falls back to the file's `java_multiple_files`; it is the default before edition 2024. */
private const val NEST_IN_FILE_CLASS_LEGACY = 3L

/**
 * Whether protoc's Java generator writes a top-level message or enum of [file] with the features
 * [features] as a class nested in the file's outer class, rather than as a class of the Java package.
 *
 * That is the `(pb.java).nest_in_file_class` feature of the type, which only the type's own features
 * set, as the feature targets messages, enums and services and so no file. It defaults to `LEGACY`
 * before edition 2024, which is the file's `java_multiple_files` option: by default the types nest.
 * Edition 2024 removes the option, and the feature defaults to `NO`. `(pb.java)` is read from the
 * unknown fields of the features, as protobuf-java has no class for it.
 */
private fun nestsInFileClass(
    file: FileDescriptorProto,
    features: FeatureSet,
): Boolean {
    val explicit =
        features.unknownFields
            .getField(JAVA_FEATURES_FIELD)
            .lengthDelimitedList
            .mapNotNull { encoded ->
                try {
                    UnknownFieldSet
                        .parseFrom(encoded)
                        .getField(NEST_IN_FILE_CLASS_FIELD)
                        .varintList
                        .lastOrNull()
                } catch (error: InvalidProtocolBufferException) {
                    throw GeneratorException("protobuf file ${file.name.quote()}: malformed (pb.java) feature: ${error.message}")
                }
            }.lastOrNull()
    return when (explicit ?: if (isEdition2024(file)) NEST_IN_FILE_CLASS_NO else NEST_IN_FILE_CLASS_LEGACY) {
        NEST_IN_FILE_CLASS_YES -> true
        NEST_IN_FILE_CLASS_NO -> false
        else -> !file.options.javaMultipleFiles
    }
}

private fun javaPackage(file: FileDescriptorProto): String = if (file.options.hasJavaPackage()) file.options.javaPackage else file.`package`

/**
 * The name of the outer class of [file], which holds its descriptor and the types that nest in it.
 * Without `java_outer_classname`, protoc derives it from the file's name: before edition 2024, the
 * name in camel case, with `OuterClass` after it when a type declared in the file, nested or not, has
 * that name already; from edition 2024, with `Proto` after the camel case name and no fallback.
 * protoc picks between the two with the `(pb.java).use_old_outer_classname_default` feature, which
 * `java_features.proto` introduces and removes in edition 2024, so no file can set it and the
 * edition alone decides it (protoc 36.2 refuses it in 2023 and 2024 files alike).
 */
private fun javaOuterClassName(file: FileDescriptorProto): String {
    if (file.options.hasJavaOuterClassname()) return file.options.javaOuterClassname
    val filename = file.name.substringAfterLast('/')
    val basename =
        when {
            filename.endsWith(".protodevel") -> filename.removeSuffix(".protodevel")
            filename.endsWith(".proto") -> filename.removeSuffix(".proto")
            else -> filename
        }
    var candidate = protocCamelCase(basename)
    val declaredNames = declaredTypeNames(file)
    if (isEdition2024(file)) {
        candidate += "Proto"
    } else if (candidate in declaredNames) {
        candidate += "OuterClass"
    }
    if (candidate in declaredNames) {
        throw GeneratorException(
            "protobuf file ${file.name.quote()} requires an explicit java_outer_classname because protoc-derived " +
                "outer class ${candidate.quote()} conflicts with a type or service declared in the file",
        )
    }
    return candidate
}

/** The names of the messages and enums of [file] at every depth, and of its services: those protoc's Java generator checks the outer class's name against. */
private fun declaredTypeNames(file: FileDescriptorProto): Set<String> =
    buildSet {
        fun addMessage(message: DescriptorProto) {
            add(message.name)
            message.enumTypeList.mapTo(this, EnumDescriptorProto::getName)
            message.nestedTypeList.forEach(::addMessage)
        }
        file.messageTypeList.forEach(::addMessage)
        file.enumTypeList.mapTo(this, EnumDescriptorProto::getName)
        file.serviceList.mapTo(this, ServiceDescriptorProto::getName)
    }

private fun protocCamelCase(input: String): String {
    val output = StringBuilder(input.length)
    var capitalizeNext = true
    input.forEachIndexed { index, character ->
        when (character) {
            in 'a'..'z' -> {
                output.append(if (capitalizeNext) character.uppercaseChar() else character)
                capitalizeNext = false
            }

            in 'A'..'Z' -> {
                output.append(if (index == 0 && !capitalizeNext) character.lowercaseChar() else character)
                capitalizeNext = false
            }

            in '0'..'9' -> {
                output.append(character)
                capitalizeNext = true
            }

            else -> {
                capitalizeNext = true
            }
        }
    }
    if (input.endsWith('#')) output.append('_')
    return output.toString()
}

private fun javaClassName(name: String): String = camelCase(name, upperFirst = true)

private fun lowerCamel(name: String): String = camelCase(name, upperFirst = false)

private fun camelCase(
    input: String,
    upperFirst: Boolean,
): String {
    val output = StringBuilder(input.length)
    var capitalizeNext = upperFirst
    input.forEachIndexed { index, character ->
        when {
            character == '_' || character == '-' || character == '.' -> {
                capitalizeNext = true
            }

            character.isDigit() -> {
                output.append(character)
                capitalizeNext = true
            }

            capitalizeNext -> {
                output.append(character.uppercaseChar())
                capitalizeNext = false
            }

            index == 0 && !upperFirst -> {
                output.append(character.lowercaseChar())
            }

            else -> {
                output.append(character)
            }
        }
    }
    return output.toString().ifEmpty { "_" }
}

private fun screamingSnake(input: String): String {
    val output = StringBuilder(input.length + 8)
    input.forEachIndexed { index, character ->
        if (character.isUpperCase() && index > 0 && input[index - 1] != '_') output.append('_')
        if (character == '-' || character == '.') output.append('_') else output.append(character.uppercaseChar())
    }
    return output.toString().ifEmpty { "_" }
}

private fun kotlinIdent(identifier: String): String =
    if (identifier in KOTLIN_KEYWORDS || !identifier.isKotlinIdentifier()) "`$identifier`" else identifier

private fun String.isKotlinIdentifier(): Boolean =
    isNotEmpty() && (first() == '_' || first().isLetter()) && drop(1).all { it == '_' || it.isLetterOrDigit() }

private fun fullProtoName(
    protoPackage: String,
    names: List<String>,
): String = "." + (listOf(protoPackage).filter(String::isNotEmpty) + names).joinToString(".")

/**
 * The output file of [file]: the proto file's name without its extension plus the file suffix,
 * under its Kotlin package's directory or, with `paths=source_relative`, the proto file's own.
 */
private fun outputFileName(
    file: FileDescriptorProto,
    options: PluginOptions,
): String {
    val input = file.name
    val slash = input.lastIndexOf('/')
    val dot = input.lastIndexOf('.')
    val extensionStart = if (dot > slash) dot else input.length
    val sourceRelative = input.substring(0, extensionStart) + options.fileSuffix
    return when (options.paths) {
        OutputPaths.SOURCE_RELATIVE -> {
            sourceRelative
        }

        OutputPaths.IMPORT -> {
            val directory = javaPackage(file).split('.').filter(String::isNotEmpty)
            (directory + sourceRelative.substring(slash + 1)).joinToString("/")
        }
    }
}

private fun kotlinFileFacadeName(protoFileName: String): String {
    val digest = MessageDigest.getInstance("SHA-256").digest(protoFileName.encodeToByteArray())
    return "TrevRpcGenerated_" +
        buildString(digest.size * 2) {
            for (byte in digest) {
                val value = byte.toInt() and 0xff
                append(HEX_DIGITS[value ushr 4])
                append(HEX_DIGITS[value and 0x0f])
            }
        }
}

private fun String.quote(): String =
    buildString {
        append('"')
        for (character in this@quote) {
            when (character) {
                '\\' -> append("\\\\")
                '"' -> append("\\\"")
                '\n' -> append("\\n")
                '\r' -> append("\\r")
                '\t' -> append("\\t")
                '$' -> append("\\$")
                else -> append(character)
            }
        }
        append('"')
    }

private class GeneratorException(
    message: String,
) : RuntimeException(message)

private val KOTLIN_KEYWORDS =
    setOf(
        "as",
        "abstract",
        "actual",
        "annotation",
        "break",
        "by",
        "catch",
        "class",
        "companion",
        "const",
        "constructor",
        "continue",
        "context",
        "crossinline",
        "data",
        "delegate",
        "do",
        "dynamic",
        "else",
        "enum",
        "expect",
        "external",
        "false",
        "field",
        "file",
        "final",
        "finally",
        "for",
        "fun",
        "get",
        "if",
        "import",
        "in",
        "infix",
        "init",
        "inline",
        "inner",
        "interface",
        "internal",
        "is",
        "lateinit",
        "noinline",
        "null",
        "object",
        "open",
        "operator",
        "out",
        "override",
        "package",
        "param",
        "private",
        "property",
        "protected",
        "public",
        "receiver",
        "reified",
        "return",
        "sealed",
        "set",
        "setparam",
        "super",
        "suspend",
        "tailrec",
        "this",
        "throw",
        "true",
        "try",
        "typealias",
        "typeof",
        "val",
        "value",
        "var",
        "vararg",
        "when",
        "where",
        "while",
    )
