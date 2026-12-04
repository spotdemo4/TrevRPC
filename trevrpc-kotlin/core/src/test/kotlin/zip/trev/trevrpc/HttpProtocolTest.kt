package zip.trev.trevrpc

import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.time.Duration.Companion.seconds

/**
 * The HTTP version of a call's response: [RpcClientStream.protocol] is read at the first response
 * frame and surfaces as [CallOptions.onProtocol] and the `protocol` of the call objects.
 */
class HttpProtocolTest {
    private val strings = MessageCodec<String>(String::encodeToByteArray, ByteArray::decodeToString)

    private fun <T> bounded(block: suspend () -> T): T = runBlocking { withTimeout(5.seconds) { block() } }

    private fun ok(): List<ResponseFrame> =
        listOf(
            ResponseFrame.Headers(Metadata.of("h" to byteArrayOf(1))),
            ResponseFrame.Message("m".encodeToByteArray()),
            ResponseFrame.Status(Status.ok(Metadata.of("t" to byteArrayOf(2)))),
        )

    private fun client(
        negotiated: HttpProtocol?,
        frames: List<ResponseFrame> = ok(),
        failure: Throwable? = null,
    ) = Client(ProtocolTransport(negotiated, frames, failure))

    @Test
    fun `the transport names are the cross-runtime ones`() {
        assertEquals(listOf("http3", "http2"), HttpProtocol.entries.map(HttpProtocol::transportName))
    }

    @Test
    fun `a unary call reports its protocol once, before the response headers and metadata`() =
        bounded {
            for (negotiated in HttpProtocol.entries) {
                val events = CopyOnWriteArrayList<String>()
                val options =
                    CallOptions(
                        onProtocol = { events += "protocol:$it" },
                        onResponseHeaders = { events += "headers" },
                        onResponseMetadata = { events += "metadata" },
                    )

                assertEquals("m", client(negotiated).unary("/svc/m", "x", strings, strings, options))

                assertEquals(listOf("protocol:$negotiated", "headers", "metadata"), events.toList())
            }
        }

    @Test
    fun `a call whose first frame is a message or a status still reports its protocol`() =
        bounded {
            val protocols = CopyOnWriteArrayList<HttpProtocol>()
            val options = CallOptions(onProtocol = { protocols += it })
            val message = listOf(ResponseFrame.Message("m".encodeToByteArray()), ResponseFrame.Status(Status.ok()))
            client(HttpProtocol.HTTP2, message).unary("/svc/m", "x", strings, strings, options)
            val failed = listOf(ResponseFrame.Status(Status(Code.NOT_FOUND, "missing")))
            runCatching { client(HttpProtocol.HTTP3, failed).unary("/svc/m", "x", strings, strings, options) }

            assertEquals(listOf(HttpProtocol.HTTP2, HttpProtocol.HTTP3), protocols.toList())
        }

    @Test
    fun `the flow calls report their protocol too`() =
        bounded {
            val protocols = CopyOnWriteArrayList<HttpProtocol>()
            val options = CallOptions(onProtocol = { protocols += it })

            val served = client(HttpProtocol.HTTP3).serverStreaming("/svc/m", "x", strings, strings, options).toList()
            assertEquals(listOf("m"), served)
            val bidi = client(HttpProtocol.HTTP2).bidirectionalStreaming("/svc/m", flowOf("a"), strings, strings, options).toList()
            assertEquals(listOf("m"), bidi)
            assertEquals("m", client(HttpProtocol.HTTP3).clientStreaming("/svc/m", flowOf("a"), strings, strings, options))

            assertEquals(listOf(HttpProtocol.HTTP3, HttpProtocol.HTTP2, HttpProtocol.HTTP3), protocols.toList())
        }

    @Test
    fun `a server-streaming call has its protocol once its headers arrive`() =
        bounded {
            val call = client(HttpProtocol.HTTP3).openServerStreaming("/svc/m", "x", strings, strings)
            assertNull(call.protocol)

            call.headers()
            assertEquals(HttpProtocol.HTTP3, call.protocol)
            assertEquals("m", call.receive())
            assertNull(call.receive())
            assertEquals(HttpProtocol.HTTP3, call.protocol)
            call.close()
        }

    @Test
    fun `a client-streaming call has its protocol once its response arrives`() =
        bounded {
            val reported = CopyOnWriteArrayList<HttpProtocol>()
            val call =
                client(HttpProtocol.HTTP2)
                    .openClientStreaming("/svc/m", strings, strings, CallOptions(onProtocol = { reported += it }))

            assertEquals("m", call.receive())
            assertEquals(HttpProtocol.HTTP2, call.protocol)
            assertEquals(listOf(HttpProtocol.HTTP2), reported.toList())
            call.close()
        }

    @Test
    fun `a bidirectional call has its protocol before any receive`() =
        bounded {
            val call = client(HttpProtocol.HTTP3).openBidirectionalStreaming("/svc/m", strings, strings)

            assertEquals(Metadata.of("h" to byteArrayOf(1)), call.headers())
            assertEquals(HttpProtocol.HTTP3, call.protocol)
            assertEquals("m", call.receive())
            call.close()
        }

    @Test
    fun `a transport that does not know its protocol reports none`() =
        bounded {
            val reported = CopyOnWriteArrayList<HttpProtocol>()
            val call =
                client(null).openServerStreaming("/svc/m", "x", strings, strings, CallOptions(onProtocol = { reported += it }))

            call.headers()
            assertEquals("m", call.receive())
            assertNull(call.protocol)
            assertEquals(emptyList<HttpProtocol>(), reported.toList())
            call.close()
        }

    @Test
    fun `a call that fails before its response begins reports no protocol`() =
        bounded {
            val reported = CopyOnWriteArrayList<HttpProtocol>()
            val failure = TrevRpcException(Status.unavailable("connection reset"))
            val options = CallOptions(onProtocol = { reported += it })

            val error =
                runCatching { client(HttpProtocol.HTTP3, emptyList(), failure).unary("/svc/m", "x", strings, strings, options) }
                    .exceptionOrNull()
            assertSame(failure, error)
            val call = client(HttpProtocol.HTTP3, emptyList(), failure).openServerStreaming("/svc/m", "x", strings, strings, options)
            runCatching { call.receive() }

            assertNull(call.protocol)
            assertEquals(emptyList<HttpProtocol>(), reported.toList())
        }

    @Test
    fun `an onProtocol that throws fails the call before the response headers are reported`() =
        bounded {
            val boom = IllegalStateException("boom")
            val headers = CopyOnWriteArrayList<Metadata>()
            val options = CallOptions(onProtocol = { throw boom }, onResponseHeaders = { headers += it })

            val error = runCatching { client(HttpProtocol.HTTP3).unary("/svc/m", "x", strings, strings, options) }.exceptionOrNull()

            assertSame(boom, error)
            assertEquals(emptyList<Metadata>(), headers.toList())
        }
}

/**
 * A transport whose streams replay [frames], then fail with [failure] if it is set. Like Cronet,
 * a stream knows its [protocol] only once its response begins: after the first [receive].
 */
private class ProtocolTransport(
    private val negotiated: HttpProtocol?,
    private val frames: List<ResponseFrame>,
    private val failure: Throwable?,
) : RpcTransport {
    override suspend fun openStream(
        request: RpcRequest,
        firstMessage: ByteArray?,
        finishSend: Boolean,
    ): RpcClientStream = ProtocolStream(negotiated, frames.iterator(), failure)
}

private class ProtocolStream(
    private val negotiated: HttpProtocol?,
    private val frames: Iterator<ResponseFrame>,
    private val failure: Throwable?,
) : RpcClientStream {
    @Volatile
    private var began = false

    override val protocol: HttpProtocol?
        get() = if (began) negotiated else null

    override suspend fun send(
        body: ByteArray,
        frameType: Long,
    ) = Unit

    override suspend fun finishSend() = Unit

    override suspend fun receive(): ResponseFrame? {
        if (!frames.hasNext()) {
            failure?.let { throw it }
            return null
        }
        began = true
        return frames.next()
    }

    override suspend fun close(cause: Throwable?) = Unit
}
