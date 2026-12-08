@file:JvmName("Protovalidate")

package zip.trev.trevrpc.protovalidate

import build.buf.protovalidate.Validator
import build.buf.protovalidate.ValidatorFactory
import build.buf.protovalidate.exceptions.ExecutionException
import build.buf.protovalidate.exceptions.ValidationException
import build.buf.validate.FieldPath
import build.buf.validate.FieldPathElement
import build.buf.validate.ValidateProto
import build.buf.validate.Violation
import build.buf.validate.Violations
import com.google.protobuf.Descriptors.Descriptor
import com.google.protobuf.Descriptors.FieldDescriptor
import com.google.protobuf.Internal
import com.google.protobuf.Message
import com.google.protobuf.MessageLite
import zip.trev.trevrpc.Code
import zip.trev.trevrpc.MessageValidator
import zip.trev.trevrpc.RequestValidator
import zip.trev.trevrpc.Status
import zip.trev.trevrpc.StatusDetail
import zip.trev.trevrpc.TrevRpcException
import java.util.concurrent.ConcurrentHashMap
import java.util.logging.Logger

/**
 * How many violations the `buf.validate.Violations` detail of a broken request lists at most, so that
 * a request breaking a rule on each of many items still fails with a status that fits a frame. Its
 * message names the first violation and counts the rest.
 */
const val MAX_DETAIL_VIOLATIONS: Int = 100

/** `buf.validate.Violations`, the type of the status detail that lists a request's violations. */
val VIOLATIONS_TYPE: String = Violations.getDescriptor().fullName

private val logger: Logger = Logger.getLogger("zip.trev.trevrpc.protovalidate")

/**
 * A [RequestValidator] that enforces the `buf.validate` rules of request messages with [validator],
 * a protovalidate-java validator, by default one from `ValidatorFactory.newBuilder().build()`. Build
 * it with a `Config` to stop at a message's first violation (`setFailFast(true)`) or to enforce
 * predefined rules (`setExtensionRegistry` with a registry that holds their extensions).
 *
 * - A message that breaks its rules fails with [Code.INVALID_ARGUMENT] and a
 *   `buf.validate.Violations` detail, as the servers report it, so one error handler serves both.
 *   [violations] reads the detail back.
 * - A rule that cannot be evaluated for a message fails it with [Code.INTERNAL]. A type whose rules
 *   cannot be evaluated for an empty message is logged as a warning on the
 *   `zip.trev.trevrpc.protovalidate` logger, to make such a rule visible when the type is first
 *   sent.
 * - A message type whose rules cannot compile fails every call sending it with [Code.INTERNAL].
 *   protovalidate-java type-checks rules when it compiles them, so a rule that names a field the
 *   message lacks is one of these.
 * - Message types without rules, directly or in a message they hold, are not checked and cost
 *   nothing.
 *
 * It checks protobuf-java messages. protobuf-javalite messages carry no descriptors, which
 * protovalidate-java needs, so a call sending one fails with [Code.INTERNAL].
 */
class ProtovalidateValidator(
    private val validator: Validator = ValidatorFactory.newBuilder().build(),
) : RequestValidator {
    /** The request types warned about, so that each warns once however many channels use this validator. */
    private val warned: MutableSet<String> = ConcurrentHashMap.newKeySet()

    /**
     * Null for a class that is not a protobuf message, such as the byte arrays of a raw codec, and for
     * a message type without rules. For the others it compiles the rules now, through the validator's
     * cache, by checking the empty message, and throws the `CompilationException` of a rule that
     * cannot compile. A rule that only fails to evaluate for the empty message's default values, such
     * as a division by a field that is 0 by default, is left to each message's own check, which fails
     * a message it cannot evaluate with [Code.INTERNAL], and logged as a warning once per type.
     */
    override fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit)? {
        if (!MessageLite::class.java.isAssignableFrom(messageClass)) return null
        require(Message::class.java.isAssignableFrom(messageClass)) {
            "protovalidate-java needs protobuf-java messages; ${messageClass.name} is a protobuf-javalite message, which has no descriptor"
        }
        @Suppress("UNCHECKED_CAST")
        val empty = Internal.getDefaultInstance(messageClass as Class<out MessageLite>) as Message
        val descriptor = empty.descriptorForType
        if (!hasRules(descriptor, HashSet())) return null
        try {
            validator.validate(empty)
        } catch (error: ExecutionException) {
            if (warned.add(descriptor.fullName)) {
                logger.warning(
                    "the buf.validate rules of ${descriptor.fullName} cannot be evaluated for an empty message (${error.message}). " +
                        "This is expected of a rule that fails for default values, such as a division by a field that is 0 by default.",
                )
            }
        }
        val validator = validator
        return { message -> validate(validator, message as Message) }
    }
}

private val global = MessageValidator(ProtovalidateValidator())

/**
 * Checks [message] as a channel with `ProtovalidateValidator()` checks a request of its type, and
 * throws the [TrevRpcException] the call would fail with: [Code.INVALID_ARGUMENT] with a
 * `buf.validate.Violations` detail for a message that breaks its rules, [Code.INTERNAL] for rules that
 * cannot be compiled or evaluated. A message of a type without rules is never invalid. The rules of
 * each message type are compiled once.
 *
 * To check with another validator, wrap a [ProtovalidateValidator] in [MessageValidator].
 */
fun validate(message: Message) = global.validate(message)

/** The violations that the `buf.validate.Violations` details of this status list, in order; empty when it has none. */
fun Status.violations(): List<Violation> = findDetails(VIOLATIONS_TYPE, Violations.parser()).flatMap { it.violationsList }

/** The violations that the `buf.validate.Violations` details of this error's status list; see [Status.violations]. */
fun TrevRpcException.violations(): List<Violation> = status.violations()

/** Checks one message with [validator], throwing the error its call fails with. */
private fun validate(
    validator: Validator,
    message: Message,
) {
    val result =
        try {
            validator.validate(message)
        } catch (error: ValidationException) {
            throw TrevRpcException(Status.internal("request validation failed: ${error.message}"), error)
        }
    if (!result.isSuccess) throw violationsError(result.violations.map { it.toProto() })
}

/** The error a request with violations [found] fails with. */
private fun violationsError(found: List<Violation>): TrevRpcException {
    var message = "validation error: ${describe(found[0])}"
    if (found.size > 1) message += " (and ${found.size - 1} more)"
    val listed = Violations.newBuilder().addAllViolations(found.take(MAX_DETAIL_VIOLATIONS)).build()
    return TrevRpcException(Status(Code.INVALID_ARGUMENT, message, details = listOf(StatusDetail(VIOLATIONS_TYPE, listed.toByteArray()))))
}

/** [violation] as protovalidate writes it: `field.path: message`. */
private fun describe(violation: Violation): String {
    val text =
        violation.message.ifEmpty { if (violation.ruleId.isNotEmpty()) "[${violation.ruleId}]" else "[unknown]" }
    val path = if (violation.hasField()) fieldPath(violation.field) else ""
    return if (path.isEmpty()) text else "$path: $text"
}

/** [path] as protovalidate-java's `FieldPathUtils.fieldPathString` writes it, such as `users["ada"].name`. */
private fun fieldPath(path: FieldPath): String =
    path.elementsList.joinToString(".") { element ->
        val subscript =
            when (element.subscriptCase) {
                FieldPathElement.SubscriptCase.INDEX -> "[${java.lang.Long.toUnsignedString(element.index)}]"
                FieldPathElement.SubscriptCase.BOOL_KEY -> "[${element.boolKey}]"
                FieldPathElement.SubscriptCase.INT_KEY -> "[${element.intKey}]"
                FieldPathElement.SubscriptCase.UINT_KEY -> "[${java.lang.Long.toUnsignedString(element.uintKey)}]"
                FieldPathElement.SubscriptCase.STRING_KEY -> "[\"${element.stringKey.replace("\\", "\\\\").replace("\"", "\\\"")}\"]"
                FieldPathElement.SubscriptCase.SUBSCRIPT_NOT_SET, null -> ""
            }
        element.fieldName + subscript
    }

/**
 * Whether [descriptor], or a message type it holds however deep, carries `buf.validate` rules. [seen]
 * breaks recursive types. Like protovalidate-java, it finds the rules whether the options were parsed
 * with the `buf.validate` extensions or kept them as unknown fields.
 */
private fun hasRules(
    descriptor: Descriptor,
    seen: MutableSet<String>,
): Boolean {
    if (!seen.add(descriptor.fullName)) return false
    val options = descriptor.options
    if (options.hasExtension(ValidateProto.message) || options.unknownFields.hasField(ValidateProto.message.number)) return true
    for (oneof in descriptor.oneofs) {
        val oneofOptions = oneof.options
        if (oneofOptions.hasExtension(ValidateProto.oneof) || oneofOptions.unknownFields.hasField(ValidateProto.oneof.number)) return true
    }
    for (field in descriptor.fields) {
        val fieldOptions = field.options
        if (fieldOptions.hasExtension(ValidateProto.field) || fieldOptions.unknownFields.hasField(ValidateProto.field.number)) return true
        // A map's entry type holds its values, so this reaches a map's value type too.
        if (field.javaType == FieldDescriptor.JavaType.MESSAGE && hasRules(field.messageType, seen)) return true
    }
    return false
}
