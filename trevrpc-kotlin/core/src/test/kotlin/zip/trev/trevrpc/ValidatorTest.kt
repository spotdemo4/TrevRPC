package zip.trev.trevrpc

import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import java.util.concurrent.atomic.AtomicInteger

class ValidatorTest {
    private val strings = MessageCodec<String>(String::encodeToByteArray, ByteArray::decodeToString)

    /** The detail a [rejectingEmpty] rejection carries, so tests can tell it arrives unchanged. */
    private val detail = StatusDetail("test.Rejection", byteArrayOf(1, 2, 3))

    /** Rejects empty strings with INVALID_ARGUMENT and [detail]; counts how often it is asked for a function. */
    private class RejectingEmpty(
        private val detail: StatusDetail,
    ) : RequestValidator {
        val asked = AtomicInteger()

        override fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit)? {
            asked.incrementAndGet()
            if (messageClass != String::class.java) return null
            return { message ->
                if ((message as String).isEmpty()) {
                    throw TrevRpcException(Status(Code.INVALID_ARGUMENT, "empty request", details = listOf(detail)))
                }
            }
        }
    }

    private fun rejectingEmpty() = RejectingEmpty(detail)

    /** Counts the streams [inner] opens, so tests can tell a rejected request opened none. */
    private class CountingTransport(
        private val inner: RpcTransport,
    ) : RpcTransport by inner {
        val opened = AtomicInteger()

        override suspend fun openStream(
            request: RpcRequest,
            firstMessage: ByteArray?,
            finishSend: Boolean,
        ): RpcClientStream {
            opened.incrementAndGet()
            return inner.openStream(request, firstMessage, finishSend)
        }
    }

    private fun transport(validator: RequestValidator) = CountingTransport(LoopbackTransport(MessageValidator(validator)))

    @Test
    fun `a unary or server-streaming request the validator rejects fails the call before a stream opens`() =
        runBlocking {
            val validator = rejectingEmpty()
            val transport = transport(validator)
            val client = Client(transport)

            assertEquals("u:x", client.unary("/test.Service/Unary", "x", strings, strings))
            val unary =
                assertThrows(TrevRpcException::class.java) { runBlocking { client.unary("/test.Service/Unary", "", strings, strings) } }
            assertEquals(Code.INVALID_ARGUMENT, unary.status.code)
            assertEquals("empty request", unary.status.message)
            assertEquals(listOf(detail), unary.status.details)

            val streamed = client.serverStreaming("/test.Service/ServerStream", "", strings, strings)
            val serverStreaming = assertThrows(TrevRpcException::class.java) { runBlocking { streamed.toList() } }
            assertEquals(Code.INVALID_ARGUMENT, serverStreaming.status.code)
            assertThrows(TrevRpcException::class.java) {
                runBlocking { client.openServerStreaming("/test.Service/ServerStream", "", strings, strings) }
            }
            assertEquals(listOf("s-1", "s-2"), client.serverStreaming("/test.Service/ServerStream", "s", strings, strings).toList())

            // Only the two valid calls reached the transport, and the validator was asked once for String.
            assertEquals(2, transport.opened.get())
            assertEquals(1, validator.asked.get())
        }

    @Test
    fun `a streamed request the validator rejects fails its send and the call goes on`() =
        runBlocking {
            val client = Client(transport(rejectingEmpty()))

            val upload = client.openClientStreaming("/test.Service/ClientStream", strings, strings)
            upload.send("a")
            val rejected = assertThrows(TrevRpcException::class.java) { runBlocking { upload.send("") } }
            assertEquals(Code.INVALID_ARGUMENT, rejected.status.code)
            upload.send("b")
            assertEquals("a,b", upload.receive())

            val bidi = client.openBidirectionalStreaming("/test.Service/Bidi", strings, strings)
            bidi.send("a")
            assertEquals("echo:a", bidi.receive())
            assertEquals(Code.INVALID_ARGUMENT, assertThrows(TrevRpcException::class.java) { runBlocking { bidi.send("") } }.status.code)
            bidi.send("b")
            assertEquals("echo:b", bidi.receive())
            bidi.closeSend()
            assertNull(bidi.receive())
        }

    @Test
    fun `the calls that send for the caller fail with the rejection`() =
        runBlocking {
            val client = Client(transport(rejectingEmpty()))

            val upload =
                assertThrows(TrevRpcException::class.java) {
                    runBlocking { client.clientStreaming("/test.Service/ClientStream", flowOf("a", "", "b"), strings, strings) }
                }
            assertEquals(Code.INVALID_ARGUMENT, upload.status.code)
            assertEquals(listOf(detail), upload.status.details)

            val bidi =
                assertThrows(TrevRpcException::class.java) {
                    runBlocking { client.bidirectionalStreaming("/test.Service/Bidi", flowOf("a", ""), strings, strings).toList() }
                }
            assertEquals(Code.INVALID_ARGUMENT, bidi.status.code)

            assertEquals("a,b", client.clientStreaming("/test.Service/ClientStream", flowOf("a", "b"), strings, strings))
        }

    @Test
    fun `a class the validator does not check is never invalid and costs one question`() {
        val validator = rejectingEmpty()
        val messages = MessageValidator(validator)
        repeat(3) { messages.validate(byteArrayOf()) }
        repeat(3) { messages.validate(42) }
        assertEquals(2, validator.asked.get())
    }

    @Test
    fun `any other exception the function throws is INVALID_ARGUMENT with it as the cause`() {
        val cause = IllegalArgumentException("name is too long")
        val messages =
            MessageValidator(
                object : RequestValidator {
                    override fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit) = { throw cause }
                },
            )
        val error = assertThrows(TrevRpcException::class.java) { messages.validate("request") }
        assertEquals(Code.INVALID_ARGUMENT, error.status.code)
        assertEquals("name is too long", error.status.message)
        assertSame(cause, error.cause)

        val unnamed =
            MessageValidator(
                object : RequestValidator {
                    override fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit) = { throw IllegalStateException() }
                },
            )
        assertEquals("java.lang.IllegalStateException", assertThrows(TrevRpcException::class.java) { unnamed.validate("x") }.status.message)
    }

    @Test
    fun `a class whose rules cannot be enforced fails every call with INTERNAL and is asked about once`() =
        runBlocking {
            val asked = AtomicInteger()
            val cause = IllegalStateException("rule does not compile")
            val validator =
                object : RequestValidator {
                    override fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit)? {
                        asked.incrementAndGet()
                        throw cause
                    }
                }
            val transport = transport(validator)
            val client = Client(transport)
            repeat(2) {
                val error =
                    assertThrows(
                        TrevRpcException::class.java,
                    ) { runBlocking { client.unary("/test.Service/Unary", "x", strings, strings) } }
                assertEquals(Code.INTERNAL, error.status.code)
                assertEquals("cannot validate java.lang.String: rule does not compile", error.status.message)
                assertSame(cause, error.cause)
            }
            assertEquals(1, asked.get())
            assertEquals(0, transport.opened.get())
        }

    @Test
    fun `a TrevRpcException from validateFunc fails every call with its own status`() {
        val unavailable = TrevRpcException(Status(Code.FAILED_PRECONDITION, "rules not loaded yet"))
        val asked = AtomicInteger()
        val messages =
            MessageValidator(
                object : RequestValidator {
                    override fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit)? {
                        asked.incrementAndGet()
                        throw unavailable
                    }
                },
            )
        repeat(2) { assertSame(unavailable, assertThrows(TrevRpcException::class.java) { messages.validate("x") }) }
        assertEquals(1, asked.get())
    }

    @Test
    fun `a transport without a validator sends every request`() =
        runBlocking {
            assertNull(LoopbackTransport().messageValidator)
            assertEquals("u:", Client(LoopbackTransport()).unary("/test.Service/Unary", "", strings, strings))
        }
}
