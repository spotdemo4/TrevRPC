package zip.trev.trevrpc

import java.util.concurrent.ConcurrentHashMap

/**
 * Checks the request messages of the calls on a transport before they are encoded; see
 * [RpcTransport.messageValidator]. `zip.trev.trevrpc:protovalidate-javalite`, for protobuf-javalite
 * messages, and `zip.trev.trevrpc:protovalidate`, for protobuf-java ones, implement it with
 * `buf.validate` rules.
 */
interface RequestValidator {
    /**
     * Returns the function that checks request messages of [messageClass], or null when they never
     * need checking, which costs their calls nothing. A [MessageValidator] asks once per class.
     * Throwing means the class's rules cannot be enforced: every call sending it then fails with
     * the [TrevRpcException] thrown, as it is, or with [Code.INTERNAL] for any other exception.
     *
     * The returned function reports a message that breaks its rules by throwing a
     * [TrevRpcException], which the call fails with as it is, normally [Code.INVALID_ARGUMENT] with
     * details that say why. Any other exception fails the call with [Code.INVALID_ARGUMENT].
     */
    fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit)?
}

/**
 * Checks single messages with a [RequestValidator], as a transport configured with one checks the
 * requests its calls send. It asks [validator] for each message class's function once and reuses it,
 * so it is meant to be built once and shared. It is safe for concurrent use.
 *
 * Tests use it to assert that a request would be rejected, without a server:
 *
 * ```
 * val error = assertThrows<TrevRpcException> { MessageValidator(validator).validate(AddRequest.getDefaultInstance()) }
 * ```
 */
class MessageValidator(
    private val validator: RequestValidator,
) {
    /** Each message class's function, which [Compiled.validate] leaves null for a class that needs no checking. */
    private val compiled = ConcurrentHashMap<Class<*>, Compiled>()

    private class Compiled(
        val validate: ((Any) -> Unit)?,
    )

    /**
     * Checks [message] as a call checks a request of its class, and throws the [TrevRpcException]
     * the call would fail with: the one the validator threw, [Code.INVALID_ARGUMENT] for any other
     * exception, and for a class whose rules cannot be enforced, the [TrevRpcException]
     * [RequestValidator.validateFunc] threw or [Code.INTERNAL]. A class the validator does not check
     * is never invalid.
     */
    fun validate(message: Any) {
        val validate = compile(message.javaClass).validate ?: return
        try {
            validate(message)
        } catch (error: TrevRpcException) {
            throw error
        } catch (error: Exception) {
            throw TrevRpcException(Status.invalidArgument(error.message ?: error.javaClass.name), error)
        }
    }

    private fun compile(messageClass: Class<*>): Compiled {
        compiled[messageClass]?.let { return it }
        val validate =
            try {
                bind(messageClass)
            } catch (error: TrevRpcException) {
                rethrowing(error)
            } catch (error: Exception) {
                failing("cannot validate ${messageClass.name}: ${error.message ?: error.javaClass.name}", error)
            }
        // Two calls that race here may both ask the validator; the first function stored wins.
        val fresh = Compiled(validate)
        return compiled.putIfAbsent(messageClass, fresh) ?: fresh
    }

    /** The validator's function, called only with instances of [messageClass]. */
    @Suppress("UNCHECKED_CAST")
    private fun <T : Any> bind(messageClass: Class<T>): ((Any) -> Unit)? = validator.validateFunc(messageClass) as ((Any) -> Unit)?
}

/** Fails closed with the validator's own status: a class whose rules cannot be enforced is never sent. */
private fun rethrowing(error: TrevRpcException): (Any) -> Unit = { throw error }

/** Fails closed: a class whose rules cannot be enforced is never sent. */
private fun failing(
    reason: String,
    cause: Exception,
): (Any) -> Unit = { throw TrevRpcException(Status.internal(reason), cause) }
