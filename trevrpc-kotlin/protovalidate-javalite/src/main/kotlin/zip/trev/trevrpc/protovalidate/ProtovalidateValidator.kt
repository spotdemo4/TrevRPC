@file:JvmName("Protovalidate")
@file:JvmMultifileClass

package zip.trev.trevrpc.protovalidate

import com.google.protobuf.MessageLite
import zip.trev.llc.protovalidatejavalite.CompiledType
import zip.trev.llc.protovalidatejavalite.ProtovalidateException
import zip.trev.llc.protovalidatejavalite.ValidationError
import zip.trev.llc.protovalidatejavalite.Validator
import zip.trev.trevrpc.Code
import zip.trev.trevrpc.MessageValidator
import zip.trev.trevrpc.RequestValidator
import zip.trev.trevrpc.Status
import zip.trev.trevrpc.TrevRpcException

/**
 * A [RequestValidator] that enforces the `buf.validate` rules of protobuf-javalite request messages
 * with [validator], a protovalidate-javalite validator. protobuf-javalite messages carry no
 * descriptors, so their rules are compiled where their code is generated, by
 * `protoc-gen-protovalidate-javalite`, which writes a class for each `.proto` file, such as
 * `UsersValidationRules` for `users.proto`. The validator takes the rules of every file whose
 * messages the channel sends:
 *
 * ```
 * val validator = ProtovalidateValidator(Validator.fromEncoded(listOf(UsersValidationRules.encoded())))
 * ```
 *
 * Build the validator with `failFast = true` to stop at a message's first violation.
 *
 * - A message that breaks its rules fails with [Code.INVALID_ARGUMENT] and a
 *   `buf.validate.Violations` detail, as the servers report it, so one error handler serves both.
 *   [violations] reads the detail back.
 * - A rule that cannot be evaluated for a message fails it with [Code.INTERNAL].
 * - A message type whose rules were not compiled, or cannot be used, fails every call sending it with
 *   [Code.INTERNAL]: a request is never sent unchecked because its file was left out of
 *   `protoc-gen-protovalidate-javalite` or of [validator]. protobuf's well-known types, such as
 *   `google.protobuf.Empty`, have no rules and are never checked.
 * - Message types without rules, directly or in a message they hold, are not checked and cost
 *   nothing.
 *
 * It checks protobuf-javalite messages; `zip.trev.trevrpc:protovalidate` checks protobuf-java ones.
 */
class ProtovalidateValidator(
    private val validator: Validator,
) : RequestValidator {
    /**
     * Null for a class that is not a protobuf message, such as the byte arrays of a raw codec, for a
     * well-known type, and for a message type without rules. For the others it plans the type's rules
     * now, and throws the `CompilationError` of a type whose rules were not compiled or cannot be used.
     */
    override fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit)? {
        if (!MessageLite::class.java.isAssignableFrom(messageClass)) return null
        // protobuf-javalite holds the well-known types, which carry no rules, and an application's
        // build compiles the rules of its own files only.
        if (messageClass.name.startsWith(WELL_KNOWN_TYPES)) return null
        @Suppress("UNCHECKED_CAST")
        val type = validator.compile(messageClass as Class<out MessageLite>)
        if (!type.hasRules) return null
        return { message -> validate(type, message as MessageLite) }
    }
}

/** The Java package of protobuf's well-known types, such as `com.google.protobuf.Empty`. */
private const val WELL_KNOWN_TYPES = "com.google.protobuf."

/**
 * Checks one message of [type], throwing the error its call fails with. To check one message as a
 * channel would, for a test, wrap the [ProtovalidateValidator] in [MessageValidator].
 */
private fun validate(
    type: CompiledType,
    message: MessageLite,
) {
    try {
        type.validate(message)
    } catch (error: ValidationError) {
        throw violationsError(error.violations)
    } catch (error: ProtovalidateException) {
        throw TrevRpcException(Status.internal("request validation failed: ${error.message}"), error)
    }
}
