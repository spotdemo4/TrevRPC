// Both modules' tests compile this file, against their own ProtovalidateValidator and the test
// schemas' messages generated for their protobuf runtime.

package zip.trev.trevrpc.protovalidate

import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import zip.trev.trevrpc.Code
import zip.trev.trevrpc.MessageValidator
import zip.trev.trevrpc.RequestValidator
import zip.trev.trevrpc.ResponseFrame
import zip.trev.trevrpc.RpcClientStream
import zip.trev.trevrpc.RpcKind
import zip.trev.trevrpc.RpcRequest
import zip.trev.trevrpc.RpcTransport
import zip.trev.trevrpc.Status
import zip.trev.trevrpc.TrevRpcException
import zip.trev.trevrpc.protovalidate.test.Batch
import zip.trev.trevrpc.protovalidate.test.BatchRequest
import zip.trev.trevrpc.protovalidate.test.BrokenRequest
import zip.trev.trevrpc.protovalidate.test.ChoiceRequest
import zip.trev.trevrpc.protovalidate.test.CreateUserRequest
import zip.trev.trevrpc.protovalidate.test.DivisorRequest
import zip.trev.trevrpc.protovalidate.test.FragileRequest
import zip.trev.trevrpc.protovalidate.test.LookupRequest
import zip.trev.trevrpc.protovalidate.test.NestedRequest
import zip.trev.trevrpc.protovalidate.test.RangeRequest
import zip.trev.trevrpc.protovalidate.test.SyntaxErrorRequest
import zip.trev.trevrpc.protovalidate.test.Tree
import zip.trev.trevrpc.protovalidate.test.User
import zip.trev.trevrpc.protovalidate.test.UsersClient
import java.util.concurrent.atomic.AtomicInteger

/**
 * What every `ProtovalidateValidator` does, whichever protobuf runtime it checks messages of: each
 * module's `ProtovalidateTest` runs these tests against its own validator, with the rules of
 * `rules.proto`.
 */
abstract class ValidatorContract {
    /** The module's validator for the test schemas, which stops at a message's first violation when [failFast] is set. */
    protected abstract fun validator(failFast: Boolean = false): RequestValidator

    private val messages by lazy { MessageValidator(validator()) }

    /** Checks [message] as a channel with [validator] checks a request of its type. */
    protected fun check(message: Any) = messages.validate(message)

    private val valid = user("ada")
    private val nameless = user("")

    @Test
    fun `a generated client fails a request that breaks its rules before sending it, with the servers' status`() =
        runBlocking {
            val server = UserServer(MessageValidator(validator()))
            val users = UsersClient(server)

            assertEquals("ada", users.create(valid).name)
            val error = assertThrows(TrevRpcException::class.java) { runBlocking { users.create(nameless) } }
            assertEquals(Code.INVALID_ARGUMENT, error.status.code)
            val violation = error.violations().single()
            assertEquals("string.min_len", violation.ruleId)
            assertEquals(
                "name",
                violation.field.elementsList
                    .single()
                    .fieldName,
            )
            assertEquals("validation error: name: ${violation.message}", error.status.message)

            assertThrows(TrevRpcException::class.java) { runBlocking { users.watch(nameless).toList() } }
            assertThrows(TrevRpcException::class.java) { runBlocking { users.upload(flowOf(valid, nameless)) } }
            assertThrows(TrevRpcException::class.java) { runBlocking { users.chat(flowOf(valid, nameless)).toList() } }
            assertEquals(listOf("ada"), users.watch(valid).toList().map(User::getName))
            // The unary call and the stream that worked; the client-streaming and bidirectional calls
            // opened before their second request was rejected.
            assertEquals(4, server.opened.get())
        }

    @Test
    fun `types without rules, directly or in a message they hold, are not checked`() {
        val validator = validator()
        assertNull(validator.validateFunc(LookupRequest::class.java))
        assertNull(validator.validateFunc(Tree::class.java))
        assertNull(validator.validateFunc(User::class.java))
        // A codec of raw bytes or strings sends no protobuf messages.
        assertNull(validator.validateFunc(ByteArray::class.java))
        assertNull(validator.validateFunc(String::class.java))

        assertNotNull(validator.validateFunc(CreateUserRequest::class.java))
        assertNotNull(validator.validateFunc(BatchRequest::class.java))
        assertNotNull(validator.validateFunc(NestedRequest::class.java))
        assertNotNull(validator.validateFunc(RangeRequest::class.java))
        assertNotNull(validator.validateFunc(ChoiceRequest::class.java))
    }

    @Test
    fun `violations name their field paths as protovalidate writes them`() {
        val map =
            BatchRequest
                .newBuilder()
                .putUsers("ada", valid)
                .putUsers("\"quoted\\\"", nameless)
                .build()
        val mapError = assertThrows(TrevRpcException::class.java) { check(map) }
        assertTrue(mapError.status.message.startsWith("validation error: users[\"\\\"quoted\\\\\\\"\"].name: "), mapError.status.message)

        val nested =
            NestedRequest
                .newBuilder()
                .setBatch(Batch.newBuilder().addUsers(valid).addUsers(nameless))
                .build()
        val nestedError = assertThrows(TrevRpcException::class.java) { check(nested) }
        assertTrue(nestedError.status.message.startsWith("validation error: batch.users[1].name: "), nestedError.status.message)
        assertEquals(
            listOf("batch", "users", "name"),
            nestedError
                .violations()
                .single()
                .field.elementsList
                .map { it.fieldName },
        )
    }

    @Test
    fun `message and oneof rules are enforced`() {
        val range =
            RangeRequest
                .newBuilder()
                .setStart(2)
                .setEnd(1)
                .build()
        val rangeError = assertThrows(TrevRpcException::class.java) { check(range) }
        val rangeViolation = rangeError.violations().single()
        assertEquals("range", rangeViolation.ruleId)
        assertEquals(false, rangeViolation.hasField())
        assertEquals("validation error: start must not be after end", rangeError.status.message)
        check(
            RangeRequest
                .newBuilder()
                .setStart(1)
                .setEnd(2)
                .build(),
        )

        val choiceError = assertThrows(TrevRpcException::class.java) { check(ChoiceRequest.getDefaultInstance()) }
        assertEquals(Code.INVALID_ARGUMENT, choiceError.status.code)
        assertEquals(1, choiceError.violations().size)
        check(ChoiceRequest.newBuilder().setA("a").build())
    }

    @Test
    fun `the detail lists at most 100 violations and the message counts the rest`() {
        val batch = BatchRequest.newBuilder()
        repeat(150) { batch.putUsers("user$it", nameless) }
        val error = assertThrows(TrevRpcException::class.java) { check(batch.build()) }
        assertEquals(MAX_DETAIL_VIOLATIONS, error.violations().size)
        assertTrue(error.status.message.endsWith(" (and 149 more)"), error.status.message)
        assertEquals(
            VIOLATIONS_TYPE,
            error.status.details
                .single()
                .type,
        )
        assertEquals("buf.validate.Violations", VIOLATIONS_TYPE)
    }

    @Test
    fun `a validator built to fail fast reports the first violation only`() {
        val empty = CreateUserRequest.getDefaultInstance()
        assertEquals(2, assertThrows(TrevRpcException::class.java) { check(empty) }.violations().size)

        val error = assertThrows(TrevRpcException::class.java) { MessageValidator(validator(failFast = true)).validate(empty) }
        assertEquals(1, error.violations().size)
        assertTrue(!error.status.message.contains("more"), error.status.message)
    }

    @Test
    fun `rules that cannot compile fail every request of the type with INTERNAL`() {
        for (message in listOf(SyntaxErrorRequest.getDefaultInstance(), BrokenRequest.getDefaultInstance())) {
            val error = assertThrows(TrevRpcException::class.java) { check(message) }
            assertEquals(Code.INTERNAL, error.status.code)
            assertTrue(error.status.message.startsWith("cannot validate ${message.javaClass.name}: "), error.status.message)
        }
    }

    @Test
    fun `a rule that cannot be evaluated fails only the messages it cannot evaluate`() {
        val divides = checkNotNull(validator().validateFunc(DivisorRequest::class.java))
        divides(DivisorRequest.newBuilder().setCount(5).build())
        val error = assertThrows(TrevRpcException::class.java) { divides(DivisorRequest.getDefaultInstance()) }
        assertEquals(Code.INTERNAL, error.status.code)
        assertTrue(error.status.message.startsWith("request validation failed: "), error.status.message)
        val broken = assertThrows(TrevRpcException::class.java) { divides(DivisorRequest.newBuilder().setCount(200).build()) }
        assertEquals("must be at most 100", broken.violations().single().message)

        val fragile = checkNotNull(validator().validateFunc(FragileRequest::class.java))
        fragile(FragileRequest.newBuilder().setNumber("5").build())
        fragile(FragileRequest.getDefaultInstance())
        assertEquals(
            Code.INTERNAL,
            assertThrows(TrevRpcException::class.java) {
                fragile(FragileRequest.newBuilder().setNumber("x").build())
            }.status.code,
        )
        assertEquals(
            Code.INVALID_ARGUMENT,
            assertThrows(TrevRpcException::class.java) {
                fragile(FragileRequest.newBuilder().setNumber("-1").build())
            }.status.code,
        )
    }

    @Test
    fun `violations reads the details of any status`() {
        assertEquals(emptyList<Any>(), Status.invalidArgument("no details").violations())
        val error = assertThrows(TrevRpcException::class.java) { check(nameless) }
        assertEquals(error.violations(), error.status.violations())
    }

    private fun user(name: String): CreateUserRequest =
        CreateUserRequest
            .newBuilder()
            .setName(name)
            .setEmail("ada@example.com")
            .build()
}

/**
 * A `Users` server in memory, whose transport checks requests with [messageValidator]. Every call
 * answers one `User` named after its first request, then OK.
 */
private class UserServer(
    override val messageValidator: MessageValidator?,
) : RpcTransport {
    val opened = AtomicInteger()

    override suspend fun openStream(
        request: RpcRequest,
        firstMessage: ByteArray?,
        finishSend: Boolean,
    ): RpcClientStream {
        opened.incrementAndGet()
        val frames = Channel<ResponseFrame>(Channel.UNLIMITED)

        fun answer(body: ByteArray) {
            val name = CreateUserRequest.parseFrom(body).name
            frames.trySend(
                ResponseFrame.Message(
                    User
                        .newBuilder()
                        .setName(name)
                        .build()
                        .toByteArray(),
                ),
            )
            frames.trySend(ResponseFrame.Status(Status.ok()))
            frames.close()
        }
        if (firstMessage != null) answer(firstMessage)
        return object : RpcClientStream {
            private var first: ByteArray? = null

            override suspend fun send(
                body: ByteArray,
                frameType: Long,
            ) {
                if (first == null) first = body
            }

            override suspend fun finishSend() {
                if (request.kind != RpcKind.UNARY && request.kind != RpcKind.SERVER_STREAMING) answer(checkNotNull(first))
            }

            override suspend fun receive(): ResponseFrame? = frames.receiveCatching().getOrNull()

            override suspend fun close(cause: Throwable?) {
                frames.close()
            }
        }
    }
}
