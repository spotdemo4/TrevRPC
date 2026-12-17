package zip.trev.trevrpc.cronet

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import org.chromium.net.BidirectionalStream
import org.chromium.net.CronetEngine
import org.chromium.net.UrlRequest
import org.chromium.net.UrlResponseInfo
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import zip.trev.trevrpc.CallOptions
import zip.trev.trevrpc.Client
import zip.trev.trevrpc.Code
import zip.trev.trevrpc.ConnectionMetadata
import zip.trev.trevrpc.DEFAULT_MAX_FRAME_SIZE
import zip.trev.trevrpc.DEFAULT_STREAM_COMPRESSION_MEMORY
import zip.trev.trevrpc.Frame
import zip.trev.trevrpc.FrameDecoder
import zip.trev.trevrpc.FrameType
import zip.trev.trevrpc.HttpProtocol
import zip.trev.trevrpc.MessageCodec
import zip.trev.trevrpc.MessageTiming
import zip.trev.trevrpc.Metadata
import zip.trev.trevrpc.Priority
import zip.trev.trevrpc.QuicVarint
import zip.trev.trevrpc.RequestValidator
import zip.trev.trevrpc.ResponseFrame
import zip.trev.trevrpc.RpcClientStream
import zip.trev.trevrpc.RpcKind
import zip.trev.trevrpc.RpcRequest
import zip.trev.trevrpc.Status
import zip.trev.trevrpc.TimedMessage
import zip.trev.trevrpc.TrevRpcException
import zip.trev.trevrpc.WireCodec
import zip.trev.trevrpc.encodeFrame
import java.net.URL
import java.net.URLConnection
import java.net.URLStreamHandlerFactory
import java.nio.ByteBuffer
import java.util.AbstractMap
import java.util.Collections
import java.util.IdentityHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executor
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.coroutines.Continuation
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.coroutines.startCoroutine
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.measureTime

@OptIn(ExperimentalCoroutinesApi::class)
class Http3RpcTransportTest {
    @Test
    fun `closed channel rejects new calls and close is idempotent`() =
        runTest {
            val channel =
                Http3RpcTransport(
                    FakeFactory(),
                    coroutineContext = coroutineContext,
                    shutdownContext = coroutineContext,
                )

            channel.close()
            channel.close()

            val error = runCatching { channel.openStream(RpcRequest("/svc/method"), byteArrayOf(), true) }.exceptionOrNull()
            assertEquals(Code.UNAVAILABLE, (error as TrevRpcException).status.code)
        }

    @Test
    fun `a call's priority opens its stream and goes in its REQUEST`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val request = RpcRequest("/example.Service/Unary", priority = Priority(urgency = 2, incremental = true))
            val call = async { transport.openStream(request, byteArrayOf(1), true) }

            runCurrent()
            assertEquals(listOf<Priority?>(Priority(urgency = 2, incremental = true)), fake.priorities)
            fake.ready()
            runCurrent()
            val written = FrameDecoder().feed(fake.onlyWrite().bytes)
            assertEquals(Priority(urgency = 2, incremental = true), WireCodec.decodeRequest(written[0].payload).priority)
            call.cancel()
        }

    @Test
    fun `a call without a priority opens its stream without one`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val call = async { transport.openStream(RpcRequest("/example.Service/Unary"), byteArrayOf(1), true) }

            runCurrent()
            assertEquals(listOf<Priority?>(null), fake.priorities)
            call.cancel()
        }

    @Test
    fun `the priority header is RFC 9218's u and i parameters`() {
        assertEquals("u=6", priorityHeader(Priority(urgency = 6)))
        assertEquals("u=0, i", priorityHeader(Priority(urgency = 0, incremental = true)))
        assertEquals("u=3", priorityHeader(Priority()))
    }

    @Test
    fun `unary writes one request and decodes one response`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val request = RpcRequest("/example.Service/Unary")
            val call = async { transport.openStream(request, byteArrayOf(1, 2), true) }

            runCurrent()
            fake.ready()
            runCurrent()
            val requestWrite = fake.onlyWrite()
            // REQUEST, the only MESSAGE and the half-close share one write.
            assertTrue(requestWrite.endOfStream)
            val written = FrameDecoder().feed(requestWrite.bytes)
            assertEquals(listOf(FrameType.REQUEST, FrameType.MESSAGE), written.map(Frame::type))
            assertRequestEquals(request, WireCodec.decodeRequest(written[0].payload))
            assertArrayEquals(byteArrayOf(1, 2), written[1].payload)
            fake.completeWrite()
            val stream = call.await()

            fake.headers(validHeaders())
            fake.deliverRead(
                headersFrame(Metadata.of("x-h" to byteArrayOf(1))) + messageFrame(byteArrayOf(7, 8, 9)) + statusFrame(Status.ok()),
                endOfStream = true,
            )
            runCurrent()

            assertEquals(1, (stream.receive() as ResponseFrame.Headers).metadata["x-h"]?.single()?.toInt())
            assertArrayEquals(byteArrayOf(7, 8, 9), (stream.receive() as ResponseFrame.Message).body)
            assertTrue((stream.receive() as ResponseFrame.Status).status.isOk)
            assertNull(stream.receive())
            assertTrue(fake.awaitCancel())
            assertEquals(1, fake.cancelCalls)
        }

    @Test
    fun `the channel checks requests with its validator, and a rejected one opens no stream`() =
        runTest {
            val validator =
                object : RequestValidator {
                    override fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit) =
                        { message -> if (message == "") throw TrevRpcException(Status.invalidArgument("empty")) }
                }
            val fake = FakeFactory()
            val transport =
                Http3RpcTransport(fake, CronetTransportOptions(validator = validator), coroutineContext, shutdownContext = coroutineContext)
            val strings = MessageCodec(String::encodeToByteArray, ByteArray::decodeToString)

            val error =
                assertThrows(TrevRpcException::class.java) { runBlocking { Client(transport).unary("/svc/method", "", strings, strings) } }
            assertEquals(Code.INVALID_ARGUMENT, error.status.code)
            assertEquals(0, transport.activeExchangeCount)
            assertNull(Http3RpcTransport(FakeFactory(), coroutineContext = coroutineContext).messageValidator)
            transport.close()
        }

    @Test
    fun `the channel offers its connection metadata, which can be replaced and removed`() =
        runTest {
            fun set(value: String) = Metadata.of("authorization" to value.encodeToByteArray())
            val options = CronetTransportOptions(connectionMetadata = set("a"))
            val transport = Http3RpcTransport(FakeFactory(), options, coroutineContext, shutdownContext = coroutineContext)

            assertEquals(ConnectionMetadata(1u, set("a")), transport.connectionMetadata)
            transport.setConnectionMetadata(set("b"))
            assertEquals(ConnectionMetadata(2u, set("b")), transport.connectionMetadata)
            transport.setConnectionMetadata(Metadata.EMPTY)
            assertNull(transport.connectionMetadata)
            assertNull(Http3RpcTransport(FakeFactory(), coroutineContext = coroutineContext).connectionMetadata)
            transport.close()
        }

    @Test
    fun `headers may precede ready and reads split and coalesced frames`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val request =
                RpcRequest(
                    "/example.Service/Bidi",
                    kindValue = RpcKind.BIDIRECTIONAL_STREAMING.value,
                )
            val opening = async { transport.openStream(request) }
            runCurrent()

            fake.headers(validHeaders("Application/TrevRPC"))
            assertEquals(1, fake.pendingReads)
            fake.ready()
            runCurrent()
            assertRequestEquals(request, decodeRequestFrame(fake.onlyWrite().bytes))
            assertFalse(opening.isCompleted)
            fake.completeWrite()
            val stream = opening.await()

            val responseBytes = messageFrame(byteArrayOf(4, 5)) + statusFrame(Status.ok())
            fake.deliverRead(responseBytes.copyOfRange(0, 3))
            runCurrent()
            assertEquals(1, fake.pendingReads)
            fake.deliverRead(responseBytes.copyOfRange(3, responseBytes.size))
            runCurrent()

            val actualMessage = stream.receive()
            val actualStatus = stream.receive()
            assertArrayEquals(byteArrayOf(4, 5), (actualMessage as ResponseFrame.Message).body)
            assertInstanceOf(ResponseFrame.Status::class.java, actualStatus)
            assertNull(stream.receive())
            assertTrue(fake.awaitCancel())
            assertEquals(1, fake.cancelCalls)
        }

    @Test
    fun `send waits for direct completion and serializes with finish`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val stream = openStreaming(transport, fake)

            val first = async { stream.send(byteArrayOf(1)) }
            val second = async { stream.send(byteArrayOf(2)) }
            val finish = async { stream.finishSend() }
            runCurrent()

            assertMessageWrite(fake.onlyWrite().bytes, byteArrayOf(1))
            assertFalse(first.isCompleted)
            assertFalse(second.isCompleted)
            assertFalse(finish.isCompleted)

            fake.completeWrite()
            runCurrent()
            assertTrue(first.isCompleted)
            assertMessageWrite(fake.onlyWrite().bytes, byteArrayOf(2))
            assertFalse(second.isCompleted)
            assertFalse(finish.isCompleted)

            fake.completeWrite()
            runCurrent()
            assertTrue(second.isCompleted)
            assertTrue(fake.onlyWrite().endOfStream)
            assertArrayEquals(byteArrayOf(), fake.onlyWrite().bytes)
            assertFalse(finish.isCompleted)

            fake.completeWrite()
            finish.await()
            stream.finishSend()
            assertEquals(0, fake.pendingWrites)

            val error = runCatching { stream.send(byteArrayOf(3)) }.exceptionOrNull() as TrevRpcException
            assertEquals(Code.CANCELLED, error.status.code)
            stream.close()
        }

    @Test
    fun `remote terminal status makes a later finish idempotent`() =
        runTest {
            val fake = FakeFactory()
            val stream =
                openStreaming(
                    Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext),
                    fake,
                )
            fake.headers(validHeaders())
            fake.deliverRead(statusFrame(Status.ok()))
            runCurrent()

            stream.finishSend()
            assertEquals(0, fake.pendingWrites)
            assertInstanceOf(ResponseFrame.Status::class.java, stream.receive())
            assertNull(stream.receive())
            assertTrue(fake.awaitCancel())
        }

    @Test
    fun `remote terminal status completes an in-flight finish`() =
        runTest {
            val fake = FakeFactory()
            val stream =
                openStreaming(
                    Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext),
                    fake,
                )
            val finish = async { stream.finishSend() }
            runCurrent()
            assertTrue(fake.onlyWrite().endOfStream)
            assertFalse(finish.isCompleted)

            fake.headers(validHeaders())
            fake.deliverRead(statusFrame(Status.ok()))
            runCurrent()

            finish.await()
            fake.completeWrite()
            assertInstanceOf(ResponseFrame.Status::class.java, stream.receive())
            assertNull(stream.receive())
            assertTrue(fake.awaitCancel())
        }

    @Test
    fun `canceling an in-flight send cancels the exchange`() =
        runTest {
            val fake = FakeFactory()
            val stream =
                openStreaming(
                    Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext),
                    fake,
                )
            val send = async { stream.send(byteArrayOf(1)) }
            runCurrent()
            assertEquals(1, fake.pendingWrites)

            send.cancel()
            runCurrent()

            assertTrue(send.isCancelled)
            assertTrue(fake.awaitCancel())
            assertEquals(1, fake.cancelCalls)
            assertInstanceOf(CancellationException::class.java, stream.receiveFailure())
        }

    @Test
    fun `a write completion that lands after its send was canceled does not replace the cancellation`() =
        runTest {
            val fake = FakeFactory()
            val stream =
                openStreaming(
                    Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext),
                    fake,
                )
            val send = async { stream.send(byteArrayOf(1)) }
            runCurrent()
            send.cancel()
            runCurrent()

            // Cronet still reports the write it was handed: the canceled call has nothing to fail.
            fake.completeWrite()

            assertTrue(send.isCancelled)
            assertInstanceOf(CancellationException::class.java, stream.receiveFailure())
            assertTrue(fake.awaitCancel())
            assertEquals(1, fake.cancelCalls)
        }

    @Test
    fun `a write completion that lands after a failed flush does not replace the transport error`() =
        runTest {
            val fake = FakeFactory()
            val stream =
                openStreaming(
                    Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext),
                    fake,
                )
            fake.failFlush(IllegalStateException("flush failed"))
            val send = async { runCatching { stream.send(byteArrayOf(1)) }.exceptionOrNull() }
            runCurrent()

            val sendError = send.await() as TrevRpcException
            assertEquals(Code.UNAVAILABLE, sendError.status.code)
            // write() was accepted before flush() failed, so Cronet may still complete it.
            fake.completeWrite()

            val receiveError = stream.receiveFailure() as TrevRpcException
            assertEquals(Code.UNAVAILABLE, receiveError.status.code)
            assertTrue(fake.awaitCancel())
            assertEquals(1, fake.cancelCalls)
        }

    @Test
    fun `a write completion that was never issued is an internal error`() =
        runTest {
            val fake = FakeFactory()
            val stream =
                openStreaming(
                    Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext),
                    fake,
                )

            fake.completeUnissuedWrite()

            val error = stream.receiveFailure() as TrevRpcException
            assertEquals(Code.INTERNAL, error.status.code)
            assertTrue(fake.awaitCancel())
        }

    @Test
    fun `response channel backpressures subsequent Cronet reads`() =
        runTest {
            val fake = FakeFactory()
            val transport =
                Http3RpcTransport(
                    fake,
                    CronetTransportOptions(responseChannelCapacity = 1),
                    coroutineContext,
                )
            val stream = openStreaming(transport, fake)
            fake.headers(validHeaders())

            // The first message fills the response channel, and the decoder blocks on the second;
            // Cronet keeps reading until RESPONSE_READ_AHEAD_CHUNKS chunks are undecoded.
            val messages = RESPONSE_READ_AHEAD_CHUNKS + 1
            for (value in 1..messages) {
                assertEquals(1, fake.pendingReads, "read $value")
                fake.deliverRead(messageFrame(byteArrayOf(value.toByte())))
                runCurrent()
            }
            assertEquals(0, fake.pendingReads)

            assertEquals(1, (stream.receive() as ResponseFrame.Message).body.single().toInt())
            runCurrent()
            assertEquals(1, fake.pendingReads, "the decoder resumes the deferred read")
            for (value in 2..messages) {
                assertEquals(value, (stream.receive() as ResponseFrame.Message).body.single().toInt())
            }
            stream.close()
        }

    @Test
    fun `Cronet reads the next chunk while the previous one is still being decoded`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext)
            val stream = openStreaming(transport, fake)
            fake.headers(validHeaders())

            // No runCurrent between reads: the decoder has not run, yet every read asks for the next.
            fake.deliverRead(messageFrame(byteArrayOf(1)))
            assertEquals(1, fake.pendingReads)
            fake.deliverRead(messageFrame(byteArrayOf(2)))
            assertEquals(1, fake.pendingReads)
            fake.deliverRead(statusFrame(Status.ok()))

            assertEquals(1, (stream.receive() as ResponseFrame.Message).body.single().toInt())
            assertEquals(2, (stream.receive() as ResponseFrame.Message).body.single().toInt())
            assertInstanceOf(ResponseFrame.Status::class.java, stream.receive())
            assertNull(stream.receive())
            assertEquals(1, fake.distinctReadBuffers, "every read reuses the call's buffer")
        }

    @Test
    fun `HTTP2 reads start shorter and other reads ask for the whole buffer`() =
        runTest {
            for ((protocol, length) in listOf(
                HttpProtocol.HTTP2 to HTTP2_INITIAL_READ_LENGTH,
                HttpProtocol.HTTP3 to 65536,
                null to 65536,
            )) {
                val fake = FakeFactory()
                val transport = Http3RpcTransport(fake, CronetTransportOptions(readBufferSize = 65536), coroutineContext)
                val stream = openStreaming(transport, fake)
                fake.headers(validHeaders(protocol = protocol))
                assertEquals(length, fake.pendingReadLength, "$protocol")
                fake.deliverRead(messageFrame(byteArrayOf(1)))
                runCurrent()
                assertEquals(1, (stream.receive() as ResponseFrame.Message).body.single().toInt())
                fake.deliverRead(statusFrame(Status.ok()))
                assertInstanceOf(ResponseFrame.Status::class.java, stream.receive())
                assertNull(stream.receive())
            }
        }

    @Test
    fun `an HTTP2 call sizes each read from how the last full one completed`() =
        runTest {
            val fake = FakeFactory()
            // The exchange stamps each read's issue with this clock, which stands still, so each
            // read's time is exactly its completedAt.
            val transport =
                Http3RpcTransport(fake, CronetTransportOptions(readBufferSize = 65536), coroutineContext, nanoTime = { 0L })
            val stream = openStreaming(transport, fake)
            fake.headers(validHeaders(protocol = HttpProtocol.HTTP2))

            // One message frame that fills a read of [length] bytes exactly.
            fun fill(length: Int): ByteArray = (length - 9 until length).map { messageFrame(ByteArray(it)) }.single { it.size == length }

            suspend fun drain() = assertInstanceOf(ResponseFrame.Message::class.java, stream.receive())
            assertEquals(HTTP2_INITIAL_READ_LENGTH, fake.pendingReadLength)
            val first = fill(HTTP2_INITIAL_READ_LENGTH)
            assertEquals(HTTP2_INITIAL_READ_LENGTH, first.size)
            fake.deliverRead(first, completedAt = 0)
            runCurrent()
            drain()
            assertEquals(2 * HTTP2_INITIAL_READ_LENGTH, fake.pendingReadLength, "full at once: twice as much")

            fake.deliverRead(fill(2 * HTTP2_INITIAL_READ_LENGTH), completedAt = 1_000 * HTTP2_READ_BATCH_NANOS)
            runCurrent()
            drain()
            assertEquals(HTTP2_INITIAL_READ_LENGTH, fake.pendingReadLength, "held for a second: half")
            stream.close()
        }

    @Test
    fun `a read Cronet rejects after the decoder took the STATUS does not fail the call`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, CronetTransportOptions(responseChannelCapacity = 1), coroutineContext)
            val stream = openStreaming(transport, fake)
            fake.headers(validHeaders())
            fake.deliverRead(messageFrame(byteArrayOf(1)))
            runCurrent()

            // The read issued after the STATUS chunk runs the decoder first, as the decoder's thread
            // would: it takes the STATUS, cancels the stream and waits to hand the STATUS on, because
            // the reader has not taken the message yet. Then Cronet rejects the read.
            fake.rejectNextRead { testScheduler.runCurrent() }
            fake.deliverRead(statusFrame(Status.ok()))

            assertEquals(1, (stream.receive() as ResponseFrame.Message).body.single().toInt())
            assertEquals(Code.OK, (stream.receive() as ResponseFrame.Status).status.code)
            assertNull(stream.receive())
        }

    @Test
    fun `a response read Cronet completes without a request fails the call`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext)
            val stream = openStreaming(transport, fake)
            fake.headers(validHeaders())
            fake.deliverRead(messageFrame(byteArrayOf(1)))
            fake.deliverUnrequestedRead(messageFrame(byteArrayOf(2)))
            runCurrent()

            val failure = stream.receiveFailure()
            assertInstanceOf(TrevRpcException::class.java, failure)
            assertEquals(Code.INTERNAL, (failure as TrevRpcException).status.code)
        }

    @Test
    fun `strict HTTP validation rejects status parameters duplicates and combined values`() =
        runTest {
            val invalid =
                listOf(
                    ResponseHeaders(503, listOf("content-type" to TREV_RPC_CONTENT_TYPE)),
                    ResponseHeaders(200, emptyList()),
                    ResponseHeaders(200, listOf("content-type" to "$TREV_RPC_CONTENT_TYPE; charset=utf-8")),
                    ResponseHeaders(
                        200,
                        listOf("content-type" to TREV_RPC_CONTENT_TYPE, "Content-Type" to TREV_RPC_CONTENT_TYPE),
                    ),
                    ResponseHeaders(200, listOf("content-type" to "$TREV_RPC_CONTENT_TYPE, $TREV_RPC_CONTENT_TYPE")),
                )

            invalid.forEach { headers ->
                val fake = FakeFactory()
                val stream =
                    openStreaming(
                        Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext),
                        fake,
                    )
                fake.headers(headers)
                val error = stream.receiveFailure()
                assertInstanceOf(TrevRpcException::class.java, error)
                assertTrue(fake.awaitCancel())
                assertEquals(1, fake.cancelCalls)
            }
        }

    @Test
    fun `early response close and partial frame are distinct outcomes`() =
        runTest {
            val earlyFake = FakeFactory()
            val early =
                openStreaming(
                    Http3RpcTransport(earlyFake, coroutineContext = coroutineContext),
                    earlyFake,
                )
            earlyFake.headers(validHeaders())
            earlyFake.deliverRead(byteArrayOf(), endOfStream = true)
            runCurrent()
            assertNull(early.receive())

            val partialFake = FakeFactory()
            val partial =
                openStreaming(
                    Http3RpcTransport(partialFake, coroutineContext = coroutineContext),
                    partialFake,
                )
            partialFake.headers(validHeaders())
            partialFake.deliverRead(byteArrayOf(0, 0x40), endOfStream = true)
            runCurrent()
            val error = partial.receiveFailure()
            assertEquals(Code.INTERNAL, (error as TrevRpcException).status.code)
        }

    @Test
    fun `unknown frames are skipped everywhere and frames decode once into response frames`() =
        runTest {
            val fake = FakeFactory()
            val stream =
                openStreaming(Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext), fake)
            fake.headers(validHeaders())
            val unknown =
                encodeFrame(0x40, ByteArray(5)) + encodeFrame(0x21, byteArrayOf()) + encodeFrame(QuicVarint.MAX_VALUE, byteArrayOf(1))
            val bytes = unknown + headersFrame(Metadata.of("x-h" to byteArrayOf(3))) + unknown + messageFrame(byteArrayOf(1)) + unknown
            // One byte at a time: every header is split across reads at every boundary.
            bytes.forEach {
                fake.deliverRead(byteArrayOf(it))
                runCurrent()
            }
            // The exchange stops reading at STATUS, so trailing unknown frames share its read.
            fake.deliverRead(statusFrame(Status.ok()) + unknown)
            runCurrent()
            assertEquals(3, (stream.receive() as ResponseFrame.Headers).metadata["x-h"]?.single()?.toInt())
            assertArrayEquals(byteArrayOf(1), (stream.receive() as ResponseFrame.Message).body)
            assertTrue((stream.receive() as ResponseFrame.Status).status.isOk)
            assertNull(stream.receive())
        }

    @Test
    fun `compressed messages travel as ZSTD_MESSAGE frames and count at the size of their message`() =
        runTest {
            val fake = FakeFactory()
            val stream =
                openStreaming(Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext), fake)
            val send = async { stream.send(COMPRESSED_PAYLOAD, FrameType.ZSTD_MESSAGE) }
            runCurrent()
            val written = FrameDecoder().feed(fake.onlyWrite().bytes).single()
            assertEquals(FrameType.ZSTD_MESSAGE, written.type)
            assertArrayEquals(COMPRESSED_PAYLOAD, written.payload)
            fake.completeWrite()
            send.await()
            fake.headers(validHeaders())
            fake.deliverRead(encodeFrame(FrameType.ZSTD_MESSAGE, COMPRESSED_PAYLOAD) + statusFrame(Status.ok()))
            runCurrent()
            val message = stream.receive() as ResponseFrame.Message
            assertTrue(message.compressed)
            assertArrayEquals(COMPRESSED_PAYLOAD, message.body)

            // The payload fits a 64-byte frame, but the 71-byte message it carries does not.
            val limited = CronetTransportOptions(maxFrameSize = 64)
            val smallFake = FakeFactory()
            val small =
                openStreaming(Http3RpcTransport(smallFake, limited, coroutineContext, shutdownContext = coroutineContext), smallFake)
            val error = runCatching { small.send(COMPRESSED_PAYLOAD, FrameType.ZSTD_MESSAGE) }.exceptionOrNull()
            assertEquals(Code.RESOURCE_EXHAUSTED, (error as TrevRpcException).status.code)
            val readFake = FakeFactory()
            val reading =
                openStreaming(Http3RpcTransport(readFake, limited, coroutineContext, shutdownContext = coroutineContext), readFake)
            readFake.headers(validHeaders())
            readFake.deliverRead(encodeFrame(FrameType.ZSTD_MESSAGE, COMPRESSED_PAYLOAD))
            runCurrent()
            assertEquals(Code.RESOURCE_EXHAUSTED, (reading.receiveFailure() as TrevRpcException).status.code)
        }

    @Test
    fun `stream-compressed messages travel as ZSTD_STREAM_MESSAGE frames and count at their declared size`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            assertEquals(DEFAULT_STREAM_COMPRESSION_MEMORY, transport.streamCompressionBudget.bytes)
            val stream = openStreaming(transport, fake)
            val send = async { stream.send(STREAM_PAYLOAD, FrameType.ZSTD_STREAM_MESSAGE) }
            runCurrent()
            val written = FrameDecoder().feed(fake.onlyWrite().bytes).single()
            assertEquals(FrameType.ZSTD_STREAM_MESSAGE, written.type)
            assertArrayEquals(STREAM_PAYLOAD, written.payload)
            fake.completeWrite()
            send.await()
            fake.headers(validHeaders())
            fake.deliverRead(encodeFrame(FrameType.ZSTD_STREAM_MESSAGE, STREAM_PAYLOAD) + statusFrame(Status.ok()))
            runCurrent()
            val message = stream.receive() as ResponseFrame.Message
            assertTrue(message.compressed)
            // The body is the chunk after the message size, still compressed.
            assertArrayEquals(STREAM_PAYLOAD.copyOfRange(2, STREAM_PAYLOAD.size), message.body)

            // The payload fits a 64-byte frame, but the 71-byte message it declares does not.
            val limited = CronetTransportOptions(maxFrameSize = 64)
            val smallFake = FakeFactory()
            val small =
                openStreaming(Http3RpcTransport(smallFake, limited, coroutineContext, shutdownContext = coroutineContext), smallFake)
            val error = runCatching { small.send(STREAM_PAYLOAD, FrameType.ZSTD_STREAM_MESSAGE) }.exceptionOrNull()
            assertEquals(Code.RESOURCE_EXHAUSTED, (error as TrevRpcException).status.code)
            val readFake = FakeFactory()
            val reading =
                openStreaming(Http3RpcTransport(readFake, limited, coroutineContext, shutdownContext = coroutineContext), readFake)
            readFake.headers(validHeaders())
            readFake.deliverRead(encodeFrame(FrameType.ZSTD_STREAM_MESSAGE, STREAM_PAYLOAD))
            runCurrent()
            assertEquals(Code.RESOURCE_EXHAUSTED, (reading.receiveFailure() as TrevRpcException).status.code)
            assertEquals(0L, CronetTransportOptions(streamCompressionMemory = 0).streamCompressionMemory)
            assertThrows(IllegalArgumentException::class.java) { CronetTransportOptions(streamCompressionMemory = -1) }
        }

    @Test
    fun `field-compressed messages travel as FIELD_MESSAGE and ZSTD_FIELD_MESSAGE frames and count at their payload size`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            assertTrue(transport.streamCompressionBudget.fieldCompression, "field compression is on by default")
            assertEquals(DEFAULT_MAX_FRAME_SIZE, transport.maxFrameSize)
            val stream = openStreaming(transport, fake)
            // The same bytes, as the payload of a FIELD_MESSAGE and, after its size, of a ZSTD_FIELD_MESSAGE.
            for (type in listOf(FrameType.FIELD_MESSAGE, FrameType.ZSTD_FIELD_MESSAGE)) {
                val payload = if (type == FrameType.FIELD_MESSAGE) FIELD_PAYLOAD else STREAM_PAYLOAD
                val send = async { stream.send(payload, type) }
                runCurrent()
                val written = FrameDecoder().feed(fake.onlyWrite().bytes).single()
                assertEquals(type, written.type)
                assertArrayEquals(payload, written.payload)
                fake.completeWrite()
                send.await()
            }
            fake.headers(validHeaders())
            fake.deliverRead(
                encodeFrame(FrameType.FIELD_MESSAGE, FIELD_PAYLOAD) +
                    encodeFrame(FrameType.ZSTD_FIELD_MESSAGE, STREAM_PAYLOAD) +
                    statusFrame(Status.ok()),
            )
            runCurrent()
            val field = stream.receive() as ResponseFrame.Message
            assertTrue(field.compressed)
            assertArrayEquals(FIELD_PAYLOAD, field.body)
            val zstdField = stream.receive() as ResponseFrame.Message
            assertTrue(zstdField.compressed)
            // The body is the chunk after the size of the field payload, still compressed.
            assertArrayEquals(STREAM_PAYLOAD.copyOfRange(2, STREAM_PAYLOAD.size), zstdField.body)

            // A ZSTD_FIELD_MESSAGE counts at the field payload it declares, here 71 bytes, a FIELD_MESSAGE at its own.
            val limited = CronetTransportOptions(maxFrameSize = 64)
            assertEquals(64, Http3RpcTransport(FakeFactory(), limited, coroutineContext, shutdownContext = coroutineContext).maxFrameSize)
            val smallFake = FakeFactory()
            val small =
                openStreaming(Http3RpcTransport(smallFake, limited, coroutineContext, shutdownContext = coroutineContext), smallFake)
            val error = runCatching { small.send(STREAM_PAYLOAD, FrameType.ZSTD_FIELD_MESSAGE) }.exceptionOrNull()
            assertEquals(Code.RESOURCE_EXHAUSTED, (error as TrevRpcException).status.code)
            val tooLong = runCatching { small.send(ByteArray(65), FrameType.FIELD_MESSAGE) }.exceptionOrNull()
            assertEquals(Code.RESOURCE_EXHAUSTED, (tooLong as TrevRpcException).status.code)
            val readFake = FakeFactory()
            val reading =
                openStreaming(Http3RpcTransport(readFake, limited, coroutineContext, shutdownContext = coroutineContext), readFake)
            readFake.headers(validHeaders())
            readFake.deliverRead(encodeFrame(FrameType.ZSTD_FIELD_MESSAGE, STREAM_PAYLOAD))
            runCurrent()
            assertEquals(Code.RESOURCE_EXHAUSTED, (reading.receiveFailure() as TrevRpcException).status.code)

            // The option turns field compression off for the channel's budget, which stays on for zstd.
            val off =
                Http3RpcTransport(
                    FakeFactory(),
                    CronetTransportOptions(fieldCompression = false),
                    coroutineContext,
                    shutdownContext = coroutineContext,
                )
            assertFalse(off.streamCompressionBudget.fieldCompression)
            assertEquals(DEFAULT_STREAM_COMPRESSION_MEMORY, off.streamCompressionBudget.bytes)
        }

    @Test
    fun `a known frame after status in the same read is forwarded for the reader to reject`() =
        runTest {
            val fake = FakeFactory()
            val stream =
                openStreaming(Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext), fake)
            fake.headers(validHeaders())
            fake.deliverRead(statusFrame(Status.ok()) + encodeFrame(0x40, byteArrayOf()) + messageFrame(byteArrayOf(2)))
            runCurrent()
            assertInstanceOf(ResponseFrame.Status::class.java, stream.receive())
            assertInstanceOf(ResponseFrame.Message::class.java, stream.receive())
            assertNull(stream.receive())
        }

    @Test
    fun `oversized frames are rejected from the header and a request frame in a response is internal`() =
        runTest {
            val oversizedFake = FakeFactory()
            val oversized =
                openStreaming(
                    Http3RpcTransport(
                        oversizedFake,
                        CronetTransportOptions(maxFrameSize = 64),
                        coroutineContext,
                        shutdownContext = coroutineContext,
                    ),
                    oversizedFake,
                )
            oversizedFake.headers(validHeaders())
            // Grease type 0x21 declaring 100 bytes: no payload needs to arrive.
            oversizedFake.deliverRead(byteArrayOf(0x21, 0x40, 100))
            runCurrent()
            assertEquals(Code.RESOURCE_EXHAUSTED, (oversized.receiveFailure() as TrevRpcException).status.code)

            val requestFake = FakeFactory()
            val requestFrame =
                openStreaming(
                    Http3RpcTransport(requestFake, coroutineContext = coroutineContext, shutdownContext = coroutineContext),
                    requestFake,
                )
            requestFake.headers(validHeaders())
            requestFake.deliverRead(encodeFrame(FrameType.REQUEST, byteArrayOf()))
            runCurrent()
            assertEquals(Code.INTERNAL, (requestFrame.receiveFailure() as TrevRpcException).status.code)

            // PRIORITY_UPDATE belongs to the request stream only.
            val updateFake = FakeFactory()
            val priorityUpdate =
                openStreaming(
                    Http3RpcTransport(updateFake, coroutineContext = coroutineContext, shutdownContext = coroutineContext),
                    updateFake,
                )
            updateFake.headers(validHeaders())
            updateFake.deliverRead(headersFrame() + encodeFrame(FrameType.PRIORITY_UPDATE, WireCodec.encode(Priority(0))))
            runCurrent()
            assertInstanceOf(ResponseFrame.Headers::class.java, priorityUpdate.receive())
            assertEquals(Code.INTERNAL, (priorityUpdate.receiveFailure() as TrevRpcException).status.code)
        }

    @Test
    fun `remote terminal status wins while direct send is still pending`() =
        runTest {
            val fake = FakeFactory()
            val transport =
                Http3RpcTransport(
                    fake,
                    CronetTransportOptions(responseChannelCapacity = 1),
                    coroutineContext,
                )
            val stream = openStreaming(transport, fake)
            val send = async { runCatching { stream.send(byteArrayOf(1)) } }
            runCurrent()
            assertFalse(fake.onlyWrite().endOfStream)
            fake.headers(validHeaders())
            fake.deliverRead(messageFrame(byteArrayOf(9)) + statusFrame(Status.unavailable("remote result")))
            runCurrent()
            fake.completeWrite()
            fake.fail(IllegalStateException("late request write failure"))
            // The pending send reports the server's status, not a cancellation.
            val sendError = send.await().exceptionOrNull() as TrevRpcException
            assertEquals(Code.UNAVAILABLE, sendError.status.code)
            assertEquals("remote result", sendError.status.message)

            assertArrayEquals(byteArrayOf(9), (stream.receive() as ResponseFrame.Message).body)
            runCurrent()
            val actual = stream.receive() as ResponseFrame.Status
            assertEquals(Code.UNAVAILABLE, actual.status.code)
            assertEquals("remote result", actual.status.message)
            assertNull(stream.receive())
            assertTrue(fake.awaitCancel())
            assertEquals(1, fake.cancelCalls)
        }

    @Test
    fun `sends on the exchange report the server's status, a clean completion, or the transport error`() =
        runTest {
            val failed = FakeFactory()
            val failedStream =
                openStreaming(
                    Http3RpcTransport(failed, coroutineContext = coroutineContext, shutdownContext = coroutineContext),
                    failed,
                )
            failed.headers(validHeaders())
            failed.deliverRead(statusFrame(Status(Code.ABORTED, "stop")))
            runCurrent()
            val abortedSend = runCatching { failedStream.send(byteArrayOf(1)) }.exceptionOrNull() as TrevRpcException
            assertEquals(Code.ABORTED, abortedSend.status.code)
            assertEquals("stop", abortedSend.status.message)
            failedStream.finishSend()

            val completed = FakeFactory()
            val completedStream =
                openStreaming(
                    Http3RpcTransport(completed, coroutineContext = coroutineContext, shutdownContext = coroutineContext),
                    completed,
                )
            completed.headers(validHeaders())
            completed.deliverRead(statusFrame(Status.ok()))
            runCurrent()
            val okSend = runCatching { completedStream.send(byteArrayOf(1)) }.exceptionOrNull() as TrevRpcException
            assertEquals(Code.CANCELLED, okSend.status.code)

            val broken = FakeFactory()
            val brokenStream =
                openStreaming(
                    Http3RpcTransport(broken, coroutineContext = coroutineContext, shutdownContext = coroutineContext),
                    broken,
                )
            broken.fail(IllegalStateException("connection reset"))
            runCurrent()
            val brokenSend = runCatching { brokenStream.send(byteArrayOf(1)) }.exceptionOrNull() as TrevRpcException
            assertEquals(Code.UNAVAILABLE, brokenSend.status.code)
            assertEquals("connection reset", brokenSend.rootCause().message)
        }

    @Test
    fun `a non-OK status fails a blocked client-streaming send with that status while the request stays open`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val call =
                openCall(fake) {
                    Client(transport, coroutineContext)
                        .openClientStreaming("/svc/m", strings, strings, CallOptions(timeout = 1.hours))
                }
            val send = async { runCatching { call.send("a") } }
            runCurrent()
            // The server does not read the request: the write never completes.
            assertEquals(1, fake.pendingWrites)

            fake.headers(validHeaders())
            fake.deliverRead(statusFrame(Status(Code.ABORTED, "stop")))
            runCurrent()

            assertTrue(send.isCompleted)
            val error = send.await().exceptionOrNull() as TrevRpcException
            assertEquals(Code.ABORTED, error.status.code)
            assertEquals("stop", error.status.message)
            val later = runCatching { call.send("b") }.exceptionOrNull() as TrevRpcException
            assertEquals(Code.ABORTED, later.status.code)
            val outcome = runCatching { call.receive() }.exceptionOrNull() as TrevRpcException
            assertEquals(Code.ABORTED, outcome.status.code)
            assertTrue(fake.awaitCancel())
        }

    @Test
    fun `a non-OK status behind more unread responses than the channel holds still fails the sends of a bidi call`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val call =
                openCall(fake) {
                    Client(transport, coroutineContext)
                        .openBidirectionalStreaming("/svc/m", strings, strings, CallOptions(timeout = 1.hours))
                }
            val send = async { runCatching { call.send("a") } }
            runCurrent()
            assertEquals(1, fake.pendingWrites)

            val responses = (0 until 20).fold(byteArrayOf()) { bytes, i -> bytes + messageFrame("m$i".encodeToByteArray()) }
            fake.headers(validHeaders())
            fake.deliverRead(responses + statusFrame(Status(Code.NOT_FOUND, "gone")))
            runCurrent()

            // Nobody receives, yet the sender learns why the call ended.
            assertTrue(send.isCompleted)
            assertEquals(Code.NOT_FOUND, (send.await().exceptionOrNull() as TrevRpcException).status.code)
            repeat(20) { assertEquals("m$it", call.receive()) }
            assertEquals(Code.NOT_FOUND, (runCatching { call.receive() }.exceptionOrNull() as TrevRpcException).status.code)
        }

    @Test
    fun `an early OK status ends sends with Cancelled and the response is still received`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val call =
                openCall(fake) {
                    Client(transport, coroutineContext)
                        .openClientStreaming("/svc/m", strings, strings, CallOptions(timeout = 1.hours))
                }
            val send = async { runCatching { call.send("a") } }
            runCurrent()
            assertEquals(1, fake.pendingWrites)

            fake.headers(validHeaders())
            fake.deliverRead(messageFrame("early".encodeToByteArray()) + statusFrame(Status.ok()))
            runCurrent()

            assertTrue(send.isCompleted)
            assertEquals(Code.CANCELLED, (send.await().exceptionOrNull() as TrevRpcException).status.code)
            assertEquals("early", call.receive())
        }

    @Test
    fun `the server's status wins when the call deadline passes after the status but before the end of the stream`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val call =
                openCall(fake) {
                    Client(transport, coroutineContext, testScheduler.timeSource)
                        .openClientStreaming("/svc/m", strings, strings, CallOptions(timeout = 100.milliseconds))
                }
            fake.headers(validHeaders())
            fake.deliverRead(messageFrame("reply".encodeToByteArray()) + statusFrame(Status.ok()))
            runCurrent()
            advanceTimeBy(250.milliseconds)

            assertEquals("reply", call.receive())
        }

    @Test
    fun `a transport error after the upload stopped is what send reports`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val call =
                openCall(fake) {
                    Client(transport, coroutineContext)
                        .openBidirectionalStreaming("/svc/m", strings, strings, CallOptions(timeout = 1.hours))
                }
            fake.headers(validHeaders())
            fake.fail(IllegalStateException("connection reset"))
            runCurrent()

            val error = runCatching { call.send("a") }.exceptionOrNull() as TrevRpcException
            assertEquals(Code.UNAVAILABLE, error.status.code)
            assertEquals("connection reset", error.rootCause().message)
            val outcome = runCatching { call.receive() }.exceptionOrNull() as TrevRpcException
            assertEquals(Code.UNAVAILABLE, outcome.status.code)
        }

    /**
     * A local close races Cronet's terminal callback. Whichever settles the call, the call settles
     * once, the lease is released and the native stream is canceled at most once. The callback asks
     * for the cancel before it marks the stream terminal, so when the callback settles the call, the
     * cancel always goes out. When the close settles it, the callback can still mark the stream
     * terminal before the close asks for the cancel, and then there is nothing left to cancel.
     *
     * Only the callback-settled rounds pin the cancel down exactly, so the test relies on both sides
     * winning some of the 500 rounds; on the dev box the callback settles about a fifth of them. A
     * close with no racing callback must cancel exactly once, which `logical close remains
     * registered until native termination and callback barrier` checks without a race.
     */
    @Test
    fun `close and terminal callbacks race to exactly one completion`() =
        runTest {
            RaceThreads(2).use { threads ->
                repeat(500) { round ->
                    val fake = FakeFactory()
                    // Close in real time: it waits for a cancel handed to a detached worker.
                    val transport =
                        Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = Dispatchers.Default)
                    val stream = openStreaming(transport, fake)
                    val cause = TrevRpcException(Status.cancelled("local close"))
                    val closed = AtomicBoolean()
                    threads.round(
                        // Close never suspends here; runBlocking would start it far behind the callback.
                        {
                            suspend { stream.close(cause) }.startCoroutine(
                                Continuation(EmptyCoroutineContext) {
                                    it.getOrThrow()
                                    closed.set(true)
                                },
                            )
                        },
                        { fake.cancelCallback() },
                    )
                    // A close that suspended would finish after the round, racing nothing.
                    assertTrue(closed.get(), "round $round: close suspended instead of finishing in the race")
                    stream.close()
                    fake.fail(IllegalStateException("late failure"))
                    val outcome = assertInstanceOf(TrevRpcException::class.java, stream.receiveFailure())
                    assertEquals(0, transport.activeExchangeCount, "round $round: the lease was not released")
                    // Close returns once every provider call, the cancel included, has finished.
                    transport.close()

                    when (outcome.status.code) {
                        Code.UNAVAILABLE -> assertEquals(1, fake.cancelCalls, "round $round: callback settled")
                        Code.CANCELLED -> assertTrue(fake.cancelCalls <= 1, "round $round: close settled, ${fake.cancelCalls} cancels")
                        else -> throw AssertionError("round $round: unexpected outcome $outcome")
                    }
                }
            }
        }

    @Test
    fun `first transport error is retained across later callbacks`() =
        runTest {
            val fake = FakeFactory()
            val stream =
                openStreaming(
                    Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext),
                    fake,
                )
            fake.fail(IllegalArgumentException("first"))
            fake.cancelCallback()
            fake.fail(IllegalStateException("second"))

            val error = stream.receiveFailure() as TrevRpcException
            assertEquals(Code.UNAVAILABLE, error.status.code)
            assertEquals("first", error.cause?.message)
            assertTrue(fake.awaitCancel())
            assertEquals(1, fake.cancelCalls)
        }

    @Test
    fun `channel close cancels and drains unary and every streaming exchange shape`() =
        runTest {
            RpcKind.entries.forEach { kind ->
                val fake = FakeFactory()
                val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
                val request = RpcRequest("/example.Service/${kind.name}", kindValue = kind.value)
                val call =
                    async {
                        runCatching {
                            if (kind == RpcKind.UNARY) {
                                transport.openStream(request, byteArrayOf(), true)
                            } else {
                                transport.openStream(request)
                            }
                        }.exceptionOrNull()
                    }
                runCurrent()
                assertEquals(1, transport.activeExchangeCount)

                val closing = async { transport.close() }
                runCurrent()
                assertTrue(fake.awaitCancel())
                assertEquals(1, fake.cancelCalls)
                assertFalse(closing.isCompleted)
                fake.cancelCallback()
                runCurrent()

                closing.await()
                assertEquals(0, transport.activeExchangeCount)
                assertInstanceOf(TrevRpcException::class.java, call.await())
            }
        }

    @Test
    fun `logical close remains registered until native termination and callback barrier`() =
        runTest {
            val fake = FakeFactory()
            val callbackDrain = ControlledCallbackDrain()
            val transport =
                Http3RpcTransport(
                    fake,
                    coroutineContext = coroutineContext,
                    callbackDrain = callbackDrain,
                    shutdownContext = coroutineContext,
                )
            val stream = openStreaming(transport, fake)

            stream.close()
            assertTrue(fake.awaitCancel())
            assertEquals(1, fake.cancelCalls)
            assertEquals(1, transport.activeExchangeCount)

            val closing = async { transport.close() }
            runCurrent()
            assertFalse(closing.isCompleted)
            assertTrue(fake.awaitCancel())
            assertEquals(1, fake.cancelCalls)

            fake.cancelCallback()
            runCurrent()
            assertEquals(0, transport.activeExchangeCount)
            assertFalse(closing.isCompleted)
            assertTrue(callbackDrain.entered.isCompleted)

            callbackDrain.release.complete(Unit)
            closing.await()
        }

    @Test
    fun `remote terminal status waits for terminal Cronet callback before deregistration`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val stream = openStreaming(transport, fake)
            fake.headers(validHeaders())
            fake.deliverRead(statusFrame(Status.ok()))
            runCurrent()

            assertInstanceOf(ResponseFrame.Status::class.java, stream.receive())
            assertNull(stream.receive())
            assertEquals(1, transport.activeExchangeCount)

            fake.cancelCallback()
            assertEquals(0, transport.activeExchangeCount)
            assertTrue(fake.awaitCancelReturned())
            transport.close()
        }

    @Test
    fun `factory failure settles both logical and native exchange state`() =
        runTest {
            val transport =
                Http3RpcTransport(
                    object : DuplexStreamFactory {
                        override fun open(
                            callback: DuplexCallback,
                            priority: Priority?,
                        ): DuplexStream = throw IllegalStateException("factory failed")
                    },
                    coroutineContext = coroutineContext,
                )

            val error = runCatching { transport.openStream(streamRequest()) }.exceptionOrNull()
            assertEquals("factory failed", error?.message)
            assertEquals(0, transport.activeExchangeCount)
            transport.close()
        }

    @Test
    fun `synchronous start failure releases native registration`() =
        runTest {
            val transport =
                Http3RpcTransport(
                    StartFailingFactory(),
                    coroutineContext = coroutineContext,
                    shutdownContext = coroutineContext,
                )

            val error = runCatching { transport.openStream(streamRequest()) }.exceptionOrNull() as TrevRpcException
            assertEquals(Code.UNAVAILABLE, error.status.code)
            assertEquals(0, transport.activeExchangeCount)
            transport.close()
        }

    @Test
    fun `canceling one close caller does not cancel the shared drain`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            openStreaming(transport, fake)

            val first = async { transport.close() }
            runCurrent()
            first.cancel()
            runCurrent()
            assertTrue(first.isCancelled)
            assertTrue(fake.awaitCancel())
            assertEquals(1, fake.cancelCalls)

            val second = async { transport.close() }
            runCurrent()
            assertFalse(second.isCompleted)
            fake.cancelCallback()
            runCurrent()
            second.await()
            transport.close()
        }

    @Test
    fun `close timeout is bounded and shared by concurrent callers`() =
        runTest {
            val fake = FakeFactory()
            val transport =
                Http3RpcTransport(
                    fake,
                    CronetTransportOptions(closeTimeout = 100.milliseconds),
                    coroutineContext,
                    shutdownContext = coroutineContext,
                )
            openStreaming(transport, fake)

            val first = async { runCatching { transport.close() }.exceptionOrNull() }
            val second = async { runCatching { transport.close() }.exceptionOrNull() }
            runCurrent()
            assertTrue(fake.awaitCancel())
            assertEquals(1, fake.cancelCalls)
            assertFalse(first.isCompleted)
            assertFalse(second.isCompleted)

            advanceTimeBy(100)
            runCurrent()
            val firstError = first.await() as TrevRpcException
            val secondError = second.await() as TrevRpcException
            assertSame(firstError, secondError)
            assertEquals(Code.UNAVAILABLE, firstError.status.code)
            assertTrue(firstError.status.message.contains("not proven quiescent"))
        }

    @Test
    fun `close timeout also bounds a stalled callback barrier`() =
        runTest {
            val fake = FakeFactory()
            val callbackDrain = ControlledCallbackDrain()
            val transport =
                Http3RpcTransport(
                    fake,
                    CronetTransportOptions(closeTimeout = 100.milliseconds),
                    coroutineContext,
                    callbackDrain,
                    shutdownContext = coroutineContext,
                )
            val stream = openStreaming(transport, fake)
            stream.close()

            val closing = async { runCatching { transport.close() }.exceptionOrNull() }
            runCurrent()
            assertTrue(fake.awaitCancel())
            fake.cancelCallback()
            assertTrue(fake.awaitCancelReturned())
            runCurrent()
            assertTrue(callbackDrain.entered.isCompleted)
            assertFalse(closing.isCompleted)

            advanceTimeBy(100)
            runCurrent()
            val error = closing.await() as TrevRpcException
            assertEquals(Code.UNAVAILABLE, error.status.code)
            assertTrue(error.status.message.contains("not proven quiescent"))
        }

    @Test
    fun `close timeout bounds a provider write that blocks synchronously`(): Unit =
        runBlocking {
            val fake = FakeFactory()
            val writeEntered = CountDownLatch(1)
            val releaseWrite = CountDownLatch(1)
            fake.blockWrite(writeEntered, releaseWrite)
            fake.cancelCallbackBeforeReturn()
            val transport =
                Http3RpcTransport(
                    fake,
                    CronetTransportOptions(closeTimeout = 100.milliseconds),
                    Dispatchers.Default,
                    shutdownContext = Dispatchers.Default,
                )
            val opening = async(Dispatchers.Default) { runCatching { transport.openStream(streamRequest()) }.exceptionOrNull() }
            assertTrue(fake.awaitOpen())
            assertTrue(fake.awaitStart())
            fake.ready()
            assertTrue(writeEntered.await(5, TimeUnit.SECONDS))

            try {
                lateinit var failure: Throwable
                val elapsed =
                    measureTime {
                        failure = checkNotNull(runCatching { transport.close() }.exceptionOrNull())
                    }
                assertEquals(Code.UNAVAILABLE, (failure as TrevRpcException).status.code)
                assertTrue(elapsed < 2.seconds)
            } finally {
                releaseWrite.countDown()
            }
            assertInstanceOf(TrevRpcException::class.java, opening.await())
        }

    @Test
    fun `close timeout bounds a provider flush that blocks synchronously`(): Unit =
        runBlocking {
            val fake = FakeFactory()
            val flushEntered = CountDownLatch(1)
            val releaseFlush = CountDownLatch(1)
            fake.blockFlush(flushEntered, releaseFlush)
            fake.cancelCallbackBeforeReturn()
            val transport =
                Http3RpcTransport(
                    fake,
                    CronetTransportOptions(closeTimeout = 100.milliseconds),
                    Dispatchers.Default,
                    shutdownContext = Dispatchers.Default,
                )
            val opening = async(Dispatchers.Default) { runCatching { transport.openStream(streamRequest()) }.exceptionOrNull() }
            assertTrue(fake.awaitOpen())
            assertTrue(fake.awaitStart())
            fake.ready()
            assertTrue(flushEntered.await(5, TimeUnit.SECONDS))

            try {
                lateinit var failure: Throwable
                val elapsed =
                    measureTime {
                        failure = checkNotNull(runCatching { transport.close() }.exceptionOrNull())
                    }
                assertEquals(Code.UNAVAILABLE, (failure as TrevRpcException).status.code)
                assertTrue(elapsed < 2.seconds)
            } finally {
                releaseFlush.countDown()
            }
            assertInstanceOf(TrevRpcException::class.java, opening.await())
        }

    @Test
    fun `callback before provider cancel returns does not report quiescence`(): Unit =
        runBlocking {
            val fake = FakeFactory()
            val cancelEntered = CountDownLatch(1)
            val releaseCancel = CountDownLatch(1)
            fake.cancelCallbackBeforeReturn()
            fake.blockCancel(cancelEntered, releaseCancel)
            val transport = Http3RpcTransport(fake, coroutineContext = Dispatchers.Default)
            val opening = async(Dispatchers.Default) { transport.openStream(streamRequest()) }
            assertTrue(fake.awaitOpen())
            assertTrue(fake.awaitStart())
            fake.ready()
            assertTrue(fake.awaitWrite())
            fake.completeWrite()
            val stream = opening.await()

            val closing = async(Dispatchers.Default) { transport.close() }
            assertTrue(cancelEntered.await(5, TimeUnit.SECONDS))
            withTimeout(5_000) {
                while (transport.activeExchangeCount != 0) yield()
            }
            assertFalse(closing.isCompleted)

            releaseCancel.countDown()
            closing.await()
            assertInstanceOf(TrevRpcException::class.java, stream.receiveFailure())
        }

    @Test
    fun `close timeout bounds a provider cancel that blocks synchronously`() =
        runBlocking {
            val fake = FakeFactory()
            val cancelEntered = CountDownLatch(1)
            val releaseCancel = CountDownLatch(1)
            fake.blockCancel(cancelEntered, releaseCancel)
            val transport =
                Http3RpcTransport(
                    fake,
                    CronetTransportOptions(closeTimeout = 100.milliseconds),
                    Dispatchers.Default,
                    shutdownContext = Dispatchers.Default,
                )
            val opening = async(Dispatchers.Default) { transport.openStream(streamRequest()) }
            assertTrue(fake.awaitOpen())
            assertTrue(fake.awaitStart())
            fake.ready()
            assertTrue(fake.awaitWrite())
            val initial = fake.onlyWrite()
            assertRequestEquals(streamRequest(), decodeRequestFrame(initial.bytes))
            fake.completeWrite()
            opening.await()

            try {
                lateinit var failure: Throwable
                val elapsed =
                    measureTime {
                        failure = checkNotNull(runCatching { transport.close() }.exceptionOrNull())
                    }
                assertTrue(cancelEntered.await(5, TimeUnit.SECONDS))
                assertEquals(Code.UNAVAILABLE, (failure as TrevRpcException).status.code)
                assertTrue(elapsed < 2.seconds)
            } finally {
                releaseCancel.countDown()
            }
        }

    @Test
    fun `close timeout bounds borrowed executor submission that blocks synchronously`() =
        runBlocking {
            val submissionEntered = CountDownLatch(1)
            val releaseSubmission = CountDownLatch(1)
            val callbackDrain =
                DrainableSerialExecutor(
                    Executor {
                        submissionEntered.countDown()
                        check(releaseSubmission.await(5, TimeUnit.SECONDS))
                    },
                )
            val transport =
                Http3RpcTransport(
                    FakeFactory(),
                    CronetTransportOptions(closeTimeout = 100.milliseconds),
                    Dispatchers.Default,
                    callbackDrain,
                    shutdownContext = Dispatchers.Default,
                )

            try {
                lateinit var failure: Throwable
                val elapsed =
                    measureTime {
                        failure = checkNotNull(runCatching { transport.close() }.exceptionOrNull())
                    }
                assertTrue(submissionEntered.await(5, TimeUnit.SECONDS))
                assertEquals(Code.UNAVAILABLE, (failure as TrevRpcException).status.code)
                assertTrue(elapsed < 2.seconds)
            } finally {
                releaseSubmission.countDown()
            }
        }

    @Test
    fun `close timeout does not block on callback executor monitor held by provider submission`() =
        runBlocking {
            val submissionEntered = CountDownLatch(1)
            val releaseSubmission = CountDownLatch(1)
            val callbackDrain =
                DrainableSerialExecutor(
                    Executor { command ->
                        command.run()
                        submissionEntered.countDown()
                        check(releaseSubmission.await(5, TimeUnit.SECONDS))
                    },
                )
            val providerSubmission =
                async(Dispatchers.Default) {
                    runCatching { callbackDrain.execute {} }.exceptionOrNull()
                }
            assertTrue(submissionEntered.await(5, TimeUnit.SECONDS))
            val transport =
                Http3RpcTransport(
                    FakeFactory(),
                    CronetTransportOptions(closeTimeout = 100.milliseconds),
                    Dispatchers.Default,
                    callbackDrain,
                )

            try {
                lateinit var failure: Throwable
                val elapsed =
                    measureTime {
                        failure = checkNotNull(runCatching { transport.close() }.exceptionOrNull())
                    }
                assertEquals(Code.UNAVAILABLE, (failure as TrevRpcException).status.code)
                assertTrue(elapsed < 2.seconds)
            } finally {
                releaseSubmission.countDown()
            }
            assertNull(providerSubmission.await())
        }

    @Test
    fun `close racing factory open cancels the registered exchange and rejects later admission`() =
        runBlocking {
            val factory = BlockingFactory()
            val transport = Http3RpcTransport(factory, coroutineContext = Dispatchers.Default)
            val opening = async(Dispatchers.Default) { runCatching { transport.openStream(streamRequest()) }.exceptionOrNull() }
            assertTrue(factory.entered.await(5, TimeUnit.SECONDS))

            val closing = async { transport.close() }
            yield()
            val rejected = runCatching { transport.openStream(streamRequest()) }.exceptionOrNull() as TrevRpcException
            assertEquals(Code.UNAVAILABLE, rejected.status.code)
            assertEquals(1, factory.openCalls)
            withTimeout(5_000) {
                while (transport.logicallyActiveExchangeCount != 0) yield()
            }

            factory.release.countDown()
            val openingError = opening.await() as TrevRpcException
            assertEquals(Code.UNAVAILABLE, openingError.status.code)
            closing.await()
            assertEquals(0, factory.stream.cancelCalls)
        }

    @Test
    fun `close racing native start cancels only after start returns`() =
        runBlocking {
            val factory = StartBlockingFactory()
            val transport = Http3RpcTransport(factory, coroutineContext = Dispatchers.Default)
            val opening = async(Dispatchers.Default) { runCatching { transport.openStream(streamRequest()) }.exceptionOrNull() }
            assertTrue(factory.stream.startEntered.await(5, TimeUnit.SECONDS))

            val closing = async { transport.close() }
            withTimeout(5_000) {
                while (transport.logicallyActiveExchangeCount != 0) yield()
            }
            assertFalse(closing.isCompleted)
            assertEquals(0, factory.stream.cancelCalls)

            factory.stream.releaseStart.countDown()
            val openingError = opening.await()
            assertInstanceOf(TrevRpcException::class.java, openingError)
            closing.await()
            assertEquals(1, factory.stream.cancelCalls)
        }

    @Test
    fun `close orchestration does not depend on exchange dispatcher progress`() =
        runBlocking {
            val transport = Http3RpcTransport(FakeFactory(), coroutineContext = StalledDispatcher())
            transport.close()
        }

    @Test
    fun `serial callback executor contains task failures and orders its barrier`() =
        runBlocking {
            val borrowed = Executors.newSingleThreadExecutor()
            try {
                val serial = DrainableSerialExecutor(borrowed)
                val events = CopyOnWriteArrayList<String>()
                serial.execute {
                    events += "first"
                    error("callback failure")
                }
                serial.execute { events += "second" }

                withTimeout(5_000) { serial.barrier() }
                events += "barrier"

                assertEquals(listOf("first", "second", "barrier"), events)
            } finally {
                borrowed.shutdown()
                assertTrue(borrowed.awaitTermination(5, TimeUnit.SECONDS))
            }
        }

    @Test
    fun `a timed call times each message by the reads that brought its first and last bytes`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val call =
                openCall(fake) {
                    Client(transport, coroutineContext)
                        .openServerStreaming("/svc/m", "x", strings, strings, CallOptions(messageTiming = true))
                }
            deliverTimedScript(fake)

            // HEADERS and the unknown frame before the first message are no part of its timing, and the
            // second message starts in the read that finished the first.
            assertEquals(TimedMessage("hello", MessageTiming(READ_ONE_AT, READ_TWO_AT, 7, 4)), call.receiveTimed())
            assertEquals(TimedMessage("bb", MessageTiming(READ_TWO_AT, READ_THREE_AT, 4, 2)), call.receiveTimed())
            assertNull(call.receiveTimed())
            assertTrue(READ_TWO_AT - READ_ONE_AT >= 30_000_000L)
        }

    @Test
    fun `a message that arrived in one read has equal times and no later bytes`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val call =
                openCall(fake) {
                    Client(transport, coroutineContext)
                        .openServerStreaming("/svc/m", "x", strings, strings, CallOptions(messageTiming = true))
                }
            fake.headers(validHeaders())
            fake.deliverRead(headersFrame() + messageFrame("one".encodeToByteArray()), completedAt = 5_000)
            runCurrent()
            fake.deliverRead(messageFrame("two".encodeToByteArray()) + statusFrame(Status.ok()), completedAt = 9_000)
            runCurrent()

            assertEquals(TimedMessage("one", MessageTiming(5_000, 5_000, 5, 0)), call.receiveTimed())
            assertEquals(TimedMessage("two", MessageTiming(9_000, 9_000, 5, 0)), call.receiveTimed())
            assertNull(call.receiveTimed())
        }

    @Test
    fun `times are those of the reads, not of when the caller receives`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val call =
                openCall(fake) {
                    Client(transport, coroutineContext)
                        .openServerStreaming("/svc/m", "x", strings, strings, CallOptions(messageTiming = true))
                }
            fake.headers(validHeaders())
            fake.deliverRead(messageFrame("one".encodeToByteArray()), completedAt = 1_000)
            runCurrent()
            fake.deliverRead(messageFrame("two".encodeToByteArray()) + statusFrame(Status.ok()), completedAt = 2_000)
            runCurrent()
            // A caller that is far behind still finds each message at the time its bytes arrived.
            delay(10.seconds)

            assertEquals(1_000L, call.receiveTimed()?.timing?.firstByteAt)
            assertEquals(2_000L, call.receiveTimed()?.timing?.firstByteAt)
        }

    @Test
    fun `a call without the option gets no timing for any message`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val call = openCall(fake) { Client(transport, coroutineContext).openServerStreaming("/svc/m", "x", strings, strings) }
            deliverTimedScript(fake)

            assertEquals(TimedMessage("hello", null), call.receiveTimed())
            assertEquals(TimedMessage("bb", null), call.receiveTimed())
            assertNull(call.receiveTimed())
        }

    @Test
    fun `a timed bidirectional call times its responses while it uploads`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val call =
                openCall(fake) {
                    Client(transport, coroutineContext)
                        .openBidirectionalStreaming("/svc/m", strings, strings, CallOptions(messageTiming = true))
                }
            // The response pump reads the response meanwhile and keeps the timing with each message.
            deliverTimedScript(fake)

            assertEquals(TimedMessage("hello", MessageTiming(READ_ONE_AT, READ_TWO_AT, 7, 4)), call.receiveTimed())
            assertEquals(TimedMessage("bb", MessageTiming(READ_TWO_AT, READ_THREE_AT, 4, 2)), call.receiveTimed())
            assertNull(call.receiveTimed())
        }

    @Test
    fun `a timed call turns on callback stamps for the channel, and an untimed one does not`() =
        runTest {
            suspend fun stampsAfter(options: CallOptions): Int {
                var stamps = 0
                val drain =
                    object : CallbackDrain {
                        override suspend fun barrier() = Unit

                        override fun timeCallbacks() {
                            stamps++
                        }
                    }
                val fake = FakeFactory()
                val transport =
                    Http3RpcTransport(fake, coroutineContext = coroutineContext, callbackDrain = drain, shutdownContext = coroutineContext)
                val call =
                    openCall(fake) { Client(transport, coroutineContext).openServerStreaming("/svc/m", "x", strings, strings, options) }
                call.close()
                return stamps
            }

            assertEquals(0, stampsAfter(CallOptions()))
            assertEquals(1, stampsAfter(CallOptions(messageTiming = true)))
        }

    @Test
    fun `serial callback executor reports when a task was handed over, not when it ran, once timed`() {
        val submitted = ArrayDeque<Runnable>()
        val serial = DrainableSerialExecutor { submitted.addLast(it) }
        var reported = -1L
        serial.execute { reported = serial.runningTaskEnqueuedAt }
        submitted.removeFirst().run()
        assertEquals(0L, reported, "untimed: no clock read")

        serial.timeCallbacks()
        val before = System.nanoTime()
        serial.execute { reported = serial.runningTaskEnqueuedAt }
        val after = System.nanoTime()
        Thread.sleep(5)
        submitted.removeFirst().run()
        assertTrue(reported in before..after, "reported $reported, handed over between $before and $after")
    }

    @Test
    fun `null write response info reaches streaming send and finish`() =
        runBlocking {
            val engine = BorrowedCronetEngine()
            val executor = Executors.newSingleThreadExecutor()
            val channel = CronetRpcChannel.create(engine, "https://example.com", executor)
            try {
                val stream = withTimeout(5.seconds) { channel.openStream(streamRequest()) }
                withTimeout(5.seconds) {
                    stream.send(byteArrayOf(1, 2, 3))
                    stream.finishSend()
                }
                assertEquals(3, engine.stream.writeCompletions)
            } finally {
                runCatching { channel.close() }
                executor.shutdown()
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS))
            }
        }

    @Test
    fun `a unary call reports the protocol of its response before its headers, and the channel follows it`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            assertNull(transport.protocol)
            val events = CopyOnWriteArrayList<String>()
            val options = CallOptions(onProtocol = { events += "protocol:$it" }, onResponseHeaders = { events += "headers" })
            val call = async { Client(transport, coroutineContext).unary("/svc/m", "x", strings, strings, options) }
            runCurrent()
            fake.ready()
            runCurrent()
            fake.completeWrite()
            assertNull(transport.protocol)

            fake.headers(validHeaders(protocol = HttpProtocol.HTTP2))
            fake.deliverRead(messageFrame("r".encodeToByteArray()) + statusFrame(Status.ok()), endOfStream = true)
            runCurrent()

            assertEquals("r", call.await())
            assertEquals(listOf("protocol:HTTP2", "headers"), events.toList())
            assertEquals(HttpProtocol.HTTP2, transport.protocol)
        }

    @Test
    fun `the channel's connection stats carry only the protocol of its latest response`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            assertNull(transport.connectionStats())
            val call = async { Client(transport, coroutineContext).unary("/svc/m", "x", strings, strings) }
            runCurrent()
            fake.ready()
            runCurrent()
            fake.completeWrite()
            fake.headers(validHeaders(protocol = HttpProtocol.HTTP3))
            fake.deliverRead(messageFrame("r".encodeToByteArray()) + statusFrame(Status.ok()), endOfStream = true)
            runCurrent()
            assertEquals("r", call.await())

            val stats = requireNotNull(transport.connectionStats())
            assertEquals(HttpProtocol.HTTP3, stats.transport)
            // Cronet has no per-connection stats.
            assertNull(stats.smoothedRtt)
            assertNull(stats.minRtt)
            assertNull(stats.congestionWindow)
            assertNull(stats.bytesSent)
            assertNull(stats.packetsLost)
            assertEquals("ConnectionStats(transport=HTTP3)", stats.toString())

            // The finished call cancels its native stream, which Cronet confirms before close returns.
            assertTrue(fake.awaitCancel())
            fake.cancelCallback()
            runCurrent()
            transport.close()
            assertNull(transport.connectionStats())
        }

    @Test
    fun `server-streaming, client-streaming and bidirectional calls report their protocol`() =
        runTest {
            for (negotiated in HttpProtocol.entries) {
                val serverFake = FakeFactory()
                val server = Http3RpcTransport(serverFake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
                val serverCall =
                    openCall(serverFake) { Client(server, coroutineContext).openServerStreaming("/svc/m", "x", strings, strings) }
                assertNull(serverCall.protocol)
                respond(serverFake, negotiated)
                serverCall.headers()
                assertEquals(negotiated, serverCall.protocol)
                assertEquals("r", serverCall.receive())
                assertNull(serverCall.receive())

                // A call that uploads has its response read for it, so it knows without a receive.
                val clientFake = FakeFactory()
                val client = Http3RpcTransport(clientFake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
                val clientCall =
                    openCall(clientFake) { Client(client, coroutineContext).openClientStreaming("/svc/m", strings, strings) }
                assertNull(clientCall.protocol)
                respond(clientFake, negotiated)
                assertEquals(negotiated, clientCall.protocol)
                assertEquals("r", clientCall.receive())

                val bidiFake = FakeFactory()
                val bidi = Http3RpcTransport(bidiFake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
                val bidiCall =
                    openCall(bidiFake) { Client(bidi, coroutineContext).openBidirectionalStreaming("/svc/m", strings, strings) }
                assertNull(bidiCall.protocol)
                respond(bidiFake, negotiated)
                assertEquals(negotiated, bidiCall.protocol)
                assertEquals("r", bidiCall.receive())
                assertNull(bidiCall.receive())
            }
        }

    @Test
    fun `a response of a protocol TrevRPC does not know is reported as unknown`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val reported = CopyOnWriteArrayList<HttpProtocol>()
            val call =
                openCall(fake) {
                    Client(transport, coroutineContext)
                        .openServerStreaming("/svc/m", "x", strings, strings, CallOptions(onProtocol = { reported += it }))
                }

            respond(fake, null)

            assertEquals("r", call.receive())
            assertNull(call.protocol)
            assertEquals(emptyList<HttpProtocol>(), reported.toList())
            assertNull(transport.protocol)
        }

    @Test
    fun `a call that fails before its response headers reports no protocol`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val reported = CopyOnWriteArrayList<HttpProtocol>()
            val call =
                openCall(fake) {
                    Client(transport, coroutineContext)
                        .openServerStreaming("/svc/m", "x", strings, strings, CallOptions(onProtocol = { reported += it }))
                }

            fake.fail(IllegalStateException("net::ERR_CONNECTION_RESET"))
            runCurrent()

            assertEquals(Code.UNAVAILABLE, (runCatching { call.receive() }.exceptionOrNull() as TrevRpcException).status.code)
            assertNull(call.protocol)
            assertEquals(emptyList<HttpProtocol>(), reported.toList())
            assertNull(transport.protocol)
        }

    @Test
    fun `a response rejected by HTTP validation still tells the channel its protocol but not the call`() =
        runTest {
            val fake = FakeFactory()
            val transport = Http3RpcTransport(fake, coroutineContext = coroutineContext, shutdownContext = coroutineContext)
            val reported = CopyOnWriteArrayList<HttpProtocol>()
            val call =
                openCall(fake) {
                    Client(transport, coroutineContext)
                        .openServerStreaming("/svc/m", "x", strings, strings, CallOptions(onProtocol = { reported += it }))
                }

            fake.headers(ResponseHeaders(415, emptyList(), HttpProtocol.HTTP3))
            runCurrent()

            assertEquals(Code.UNAVAILABLE, (runCatching { call.receive() }.exceptionOrNull() as TrevRpcException).status.code)
            assertNull(call.protocol)
            assertEquals(emptyList<HttpProtocol>(), reported.toList())
            assertEquals(HttpProtocol.HTTP3, transport.protocol)
        }

    @Test
    fun `the Cronet channel keeps each call's protocol and reports the latest response's`() =
        runBlocking {
            val engine = BorrowedCronetEngine()
            val executor = Executors.newSingleThreadExecutor()
            val channel = CronetRpcChannel.create(engine, "https://example.com", executor)
            try {
                assertNull(channel.protocol)
                // What Cronet's bidirectional streams, every TrevRPC call, report for HTTP/3.
                val h3 = withTimeout(5.seconds) { channel.openStream(streamRequest()) }
                assertNull(h3.protocol)
                engine.streams[0].respond("quic/1+spdy/3")
                assertEquals(HttpProtocol.HTTP3, h3.protocol)
                assertEquals(HttpProtocol.HTTP3, channel.protocol)

                // Cronet falls back for the next stream while the first stays on HTTP/3.
                val h2 = withTimeout(5.seconds) { channel.openStream(streamRequest()) }
                assertEquals(HttpProtocol.HTTP3, channel.protocol)
                engine.streams[1].respond("h2")
                assertEquals(HttpProtocol.HTTP2, h2.protocol)
                assertEquals(HttpProtocol.HTTP3, h3.protocol)
                assertEquals(HttpProtocol.HTTP2, channel.protocol)

                val unknown = withTimeout(5.seconds) { channel.openStream(streamRequest()) }
                engine.streams[2].respond("http/1.1")
                assertNull(unknown.protocol)
                assertNull(channel.protocol)

                // The ALPN id a UrlRequest reports is HTTP/3 too.
                val alpn = withTimeout(5.seconds) { channel.openStream(streamRequest()) }
                engine.streams[3].respond("h3")
                assertEquals(HttpProtocol.HTTP3, alpn.protocol)
                assertEquals(HttpProtocol.HTTP3, channel.protocol)
            } finally {
                runCatching { channel.close() }
                executor.shutdown()
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS))
            }
        }

    @Test
    fun `channel close never shuts down borrowed engine or executor`() =
        runBlocking {
            val engine = BorrowedCronetEngine()
            val executor = Executors.newSingleThreadExecutor()
            try {
                val channel = CronetRpcChannel.create(engine, "https://example.com", executor)
                val stream = channel.openStream(streamRequest())
                assertEquals(1, engine.openCalls)
                assertInstanceOf(DrainableSerialExecutor::class.java, engine.callbackExecutor)
                assertFalse(engine.callbackExecutor === executor)
                assertSame(engine.callbackExecutor, engine.stream.callbackExecutor)
                channel.close()

                assertEquals(1, engine.stream.cancelCalls)
                assertInstanceOf(TrevRpcException::class.java, stream.receiveFailure())
                assertEquals(0, engine.shutdownCalls)
                assertFalse(executor.isShutdown)
            } finally {
                executor.shutdown()
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS))
            }
        }
}

@OptIn(ExperimentalCoroutinesApi::class)
private suspend fun TestScope.openStreaming(
    transport: Http3RpcTransport,
    fake: FakeFactory,
    request: RpcRequest = streamRequest(),
): RpcClientStream {
    val opening = async { transport.openStream(request) }
    runCurrent()
    fake.ready()
    runCurrent()
    assertFalse(opening.isCompleted)
    val initial = fake.onlyWrite()
    assertFalse(initial.endOfStream)
    assertRequestEquals(request, decodeRequestFrame(initial.bytes))
    fake.completeWrite()
    return opening.await()
}

private fun Throwable.rootCause(): Throwable = generateSequence(this) { it.cause }.last()

private val strings = MessageCodec<String>(String::encodeToByteArray, ByteArray::decodeToString)

/** Opens a call through [open], completing the REQUEST write the way a reading server would. */
@OptIn(ExperimentalCoroutinesApi::class)
private suspend fun <T> TestScope.openCall(
    fake: FakeFactory,
    open: suspend () -> T,
): T {
    val opening = async { open() }
    runCurrent()
    fake.ready()
    runCurrent()
    fake.completeWrite()
    return opening.await()
}

private suspend fun RpcClientStream.receiveFailure(): Throwable =
    runCatching { receive() }.exceptionOrNull() ?: error("receive unexpectedly succeeded")

private fun validHeaders(
    contentType: String = TREV_RPC_CONTENT_TYPE,
    protocol: HttpProtocol? = null,
): ResponseHeaders = ResponseHeaders(200, listOf("Content-Type" to contentType), protocol)

/** The response a server answers `Client` calls with: one message "r" and an OK status, over [protocol]. */
@OptIn(ExperimentalCoroutinesApi::class)
private fun TestScope.respond(
    fake: FakeFactory,
    protocol: HttpProtocol?,
) {
    fake.headers(validHeaders(protocol = protocol))
    fake.deliverRead(messageFrame("r".encodeToByteArray()) + statusFrame(Status.ok()))
    runCurrent()
}

/** When the three reads of [deliverTimedScript] completed, 30 ms and 60 ms apart. */
private const val READ_ONE_AT = 1_000_000L
private const val READ_TWO_AT = 31_000_000L
private const val READ_THREE_AT = 91_000_000L

/**
 * Delivers a response of two messages over three reads: the first read has HEADERS, a frame of an
 * unknown type, and the first three bytes of "hello"'s frame; the second the rest of it and the
 * first two bytes of "bb"'s frame; the third the rest of that and the STATUS.
 */
@OptIn(ExperimentalCoroutinesApi::class)
private fun TestScope.deliverTimedScript(fake: FakeFactory) {
    val hello = messageFrame("hello".encodeToByteArray())
    val bb = messageFrame("bb".encodeToByteArray())
    fake.headers(validHeaders())
    fake.deliverRead(headersFrame() + encodeFrame(20, ByteArray(3)) + hello.copyOfRange(0, 3), completedAt = READ_ONE_AT)
    runCurrent()
    fake.deliverRead(hello.copyOfRange(3, hello.size) + bb.copyOfRange(0, 2), completedAt = READ_TWO_AT)
    runCurrent()
    fake.deliverRead(bb.copyOfRange(2, bb.size) + statusFrame(Status.ok()), completedAt = READ_THREE_AT)
    runCurrent()
}

private fun decodeRequestFrame(bytes: ByteArray): RpcRequest {
    val frame = FrameDecoder().feed(bytes).first()
    assertEquals(FrameType.REQUEST, frame.type)
    return WireCodec.decodeRequest(frame.payload)
}

/** `ok.small` of the compression golden vectors: a 71-byte message compressed into 23 bytes. */
private val COMPRESSED_PAYLOAD =
    "2101478d0000203238397d047c00cac4a5bd2f4f413605".chunked(2).map { it.toInt(16).toByte() }.toByteArray()

/** A FIELD_MESSAGE payload: field 1 of a message of its direction, as a first message writes it. */
private val FIELD_PAYLOAD = "000101000a0868656c6c6f776f726c64".chunked(2).map { it.toInt(16).toByte() }.toByteArray()

/** `stream.plain.1` of the compression golden vectors: a 71-byte message in a 12-byte chunk. */
private val STREAM_PAYLOAD = "40474c000010317d0100a2a00108".chunked(2).map { it.toInt(16).toByte() }.toByteArray()

private fun assertMessageWrite(
    bytes: ByteArray,
    expected: ByteArray,
) {
    val frame = FrameDecoder().feed(bytes).single()
    assertEquals(FrameType.MESSAGE, frame.type)
    assertArrayEquals(expected, frame.payload)
}

private fun assertRequestEquals(
    expected: RpcRequest,
    actual: RpcRequest,
) {
    assertEquals(expected.method, actual.method)
    assertEquals(expected.kindValue, actual.kindValue)
    assertEquals(expected.timeoutNanos, actual.timeoutNanos)
    assertEquals(expected.metadata, actual.metadata)
}

private class FakeFactory : DuplexStreamFactory {
    private lateinit var callback: DuplexCallback
    private val stream = FakeStream()
    private val opened = CountDownLatch(1)

    val cancelCalls: Int
        get() = stream.cancelCalls

    fun awaitCancel(): Boolean = stream.cancelObserved.await(5, TimeUnit.SECONDS)

    fun awaitCancelReturned(): Boolean = stream.cancelReturned.await(5, TimeUnit.SECONDS)

    fun awaitOpen(): Boolean = opened.await(5, TimeUnit.SECONDS)

    fun awaitStart(): Boolean = stream.startObserved.await(5, TimeUnit.SECONDS)

    fun awaitWrite(): Boolean = stream.writeObserved.await(5, TimeUnit.SECONDS)

    val pendingReads: Int
        get() = stream.reads.size

    val distinctReadBuffers: Int
        get() = stream.readBuffers.size

    /** How many bytes the pending read asks for. */
    val pendingReadLength: Int
        get() = stream.reads.single().remaining()

    val pendingWrites: Int
        get() = stream.writes.size

    /** The priority of each stream opened, in order. */
    val priorities = mutableListOf<Priority?>()

    override fun open(
        callback: DuplexCallback,
        priority: Priority?,
    ): DuplexStream {
        this.callback = callback
        priorities += priority
        opened.countDown()
        return stream
    }

    fun ready() = callback.onReady(stream)

    fun headers(headers: ResponseHeaders) = callback.onHeaders(stream, headers)

    fun deliverRead(
        bytes: ByteArray,
        endOfStream: Boolean = false,
        completedAt: Long = System.nanoTime(),
    ) {
        val buffer = stream.reads.removeFirst()
        check(bytes.size <= buffer.remaining())
        buffer.put(bytes)
        callback.onRead(stream, buffer, endOfStream, completedAt)
    }

    /** Completes a read while the exchange's own read is still pending. */
    fun deliverUnrequestedRead(bytes: ByteArray) {
        val buffer = ByteBuffer.allocateDirect(bytes.size)
        buffer.put(bytes)
        callback.onRead(stream, buffer, false, System.nanoTime())
    }

    fun onlyWrite(): FakeWrite = stream.writes.single()

    fun completeWrite() {
        val write = stream.writes.removeFirst()
        write.buffer.position(write.buffer.limit())
        callback.onWrite(stream, write.buffer, write.endOfStream)
    }

    fun fail(error: Throwable) = callback.onFailed(stream, error)

    /** Completes a write the exchange never issued. */
    fun completeUnissuedWrite() = callback.onWrite(stream, ByteBuffer.allocateDirect(1), false)

    fun failFlush(error: Throwable) {
        stream.flushError = error
    }

    fun cancelCallback() = callback.onCanceled(stream)

    fun blockWrite(
        entered: CountDownLatch,
        release: CountDownLatch,
    ) {
        stream.writeEntered = entered
        stream.releaseWrite = release
    }

    fun blockFlush(
        entered: CountDownLatch,
        release: CountDownLatch,
    ) {
        stream.flushEntered = entered
        stream.releaseFlush = release
    }

    fun rejectNextRead(action: () -> Unit) {
        stream.rejectNextRead = action
    }

    fun cancelCallbackBeforeReturn() {
        stream.cancelAction = { callback.onCanceled(stream) }
    }

    fun blockCancel(
        entered: CountDownLatch,
        release: CountDownLatch,
    ) {
        stream.cancelEntered = entered
        stream.releaseCancel = release
    }
}

private class FakeStream : DuplexStream {
    val reads = ArrayDeque<ByteBuffer>()
    val readBuffers: MutableSet<ByteBuffer> = Collections.newSetFromMap(IdentityHashMap())
    val writes = ArrayDeque<FakeWrite>()
    var cancelCalls = 0
    val cancelObserved = CountDownLatch(1)
    val cancelReturned = CountDownLatch(1)
    val startObserved = CountDownLatch(1)
    val writeObserved = CountDownLatch(1)
    var writeEntered: CountDownLatch? = null
    var releaseWrite: CountDownLatch? = null
    var flushEntered: CountDownLatch? = null
    var releaseFlush: CountDownLatch? = null
    var flushError: Throwable? = null
    var cancelAction: (() -> Unit)? = null

    /** Runs inside the next read, which then fails as Cronet fails a read on a canceled stream. */
    var rejectNextRead: (() -> Unit)? = null
    var cancelEntered: CountDownLatch? = null
    var releaseCancel: CountDownLatch? = null

    override fun start() {
        startObserved.countDown()
    }

    override fun read(buffer: ByteBuffer) {
        check(buffer.isDirect)
        rejectNextRead?.let { action ->
            rejectNextRead = null
            action()
            throw IllegalStateException("Unexpected read attempt.")
        }
        check(reads.isEmpty()) { "only one read may be in flight" }
        check(buffer.position() == 0 && buffer.limit() > 0) { "a read buffer must be cleared" }
        reads.add(buffer)
        readBuffers.add(buffer)
    }

    override fun write(
        buffer: ByteBuffer,
        endOfStream: Boolean,
    ) {
        check(buffer.isDirect)
        writeEntered?.countDown()
        releaseWrite?.let { check(it.await(5, TimeUnit.SECONDS)) { "write release timed out" } }
        check(writes.isEmpty()) { "only one write may be in flight" }
        val copy = buffer.duplicate()
        val bytes = ByteArray(copy.remaining())
        copy.get(bytes)
        writes.add(FakeWrite(buffer, bytes, endOfStream))
        writeObserved.countDown()
    }

    override fun flush() {
        flushEntered?.countDown()
        releaseFlush?.let { check(it.await(5, TimeUnit.SECONDS)) { "flush release timed out" } }
        flushError?.let { throw it }
    }

    override fun cancel() {
        cancelCalls++
        cancelObserved.countDown()
        cancelAction?.invoke()
        cancelEntered?.countDown()
        releaseCancel?.let { check(it.await(5, TimeUnit.SECONDS)) }
        cancelReturned.countDown()
    }
}

private data class FakeWrite(
    val buffer: ByteBuffer,
    val bytes: ByteArray,
    val endOfStream: Boolean,
)

private class ControlledCallbackDrain : CallbackDrain {
    val entered = kotlinx.coroutines.CompletableDeferred<Unit>()
    val release = kotlinx.coroutines.CompletableDeferred<Unit>()

    override suspend fun barrier() {
        entered.complete(Unit)
        release.await()
    }
}

private class BlockingFactory : DuplexStreamFactory {
    val entered = CountDownLatch(1)
    val release = CountDownLatch(1)
    val stream = CancelCompletingStream()
    var openCalls = 0

    override fun open(
        callback: DuplexCallback,
        priority: Priority?,
    ): DuplexStream {
        openCalls++
        stream.callback = callback
        entered.countDown()
        check(release.await(5, TimeUnit.SECONDS)) { "factory release timed out" }
        return stream
    }
}

private class CancelCompletingStream : DuplexStream {
    lateinit var callback: DuplexCallback
    var cancelCalls = 0

    override fun start() = Unit

    override fun read(buffer: ByteBuffer) = Unit

    override fun write(
        buffer: ByteBuffer,
        endOfStream: Boolean,
    ) = Unit

    override fun flush() = Unit

    override fun cancel() {
        cancelCalls++
        callback.onCanceled(this)
    }
}

private class StartFailingFactory : DuplexStreamFactory {
    override fun open(
        callback: DuplexCallback,
        priority: Priority?,
    ): DuplexStream =
        object : DuplexStream {
            override fun start(): Unit = throw IllegalStateException("start failed")

            override fun read(buffer: ByteBuffer) = Unit

            override fun write(
                buffer: ByteBuffer,
                endOfStream: Boolean,
            ) = Unit

            override fun flush() = Unit

            override fun cancel() = Unit
        }
}

private class StartBlockingFactory : DuplexStreamFactory {
    val stream = StartBlockingStream()

    override fun open(
        callback: DuplexCallback,
        priority: Priority?,
    ): DuplexStream = stream.also { it.callback = callback }
}

private class StartBlockingStream : DuplexStream {
    val startEntered = CountDownLatch(1)
    val releaseStart = CountDownLatch(1)
    lateinit var callback: DuplexCallback
    var cancelCalls = 0

    override fun start() {
        startEntered.countDown()
        check(releaseStart.await(5, TimeUnit.SECONDS)) { "start release timed out" }
    }

    override fun read(buffer: ByteBuffer) = Unit

    override fun write(
        buffer: ByteBuffer,
        endOfStream: Boolean,
    ) = Unit

    override fun flush() = Unit

    override fun cancel() {
        cancelCalls++
        callback.onCanceled(this)
    }
}

private class StalledDispatcher : CoroutineDispatcher() {
    override fun dispatch(
        context: CoroutineContext,
        block: Runnable,
    ) = Unit
}

@Suppress("OVERRIDE_DEPRECATION")
private class BorrowedCronetEngine : CronetEngine() {
    var shutdownCalls = 0
    var openCalls = 0
    lateinit var callbackExecutor: Executor
    lateinit var stream: AdapterCronetStream
    val streams = CopyOnWriteArrayList<AdapterCronetStream>()

    override fun getVersionString(): String = "fake"

    override fun shutdown() {
        shutdownCalls++
    }

    override fun newBidirectionalStreamBuilder(
        url: String,
        callback: BidirectionalStream.Callback,
        executor: Executor,
    ): BidirectionalStream.Builder {
        openCalls++
        callbackExecutor = executor
        return AdapterCronetBuilder {
            AdapterCronetStream(callback, executor).also {
                stream = it
                streams += it
            }
        }
    }

    override fun startNetLogToFile(
        fileName: String,
        logAll: Boolean,
    ) = Unit

    override fun stopNetLog() = Unit

    override fun getGlobalMetricsDeltas(): ByteArray = byteArrayOf()

    override fun openConnection(url: URL): URLConnection = throw UnsupportedOperationException()

    override fun createURLStreamHandlerFactory(): URLStreamHandlerFactory = throw UnsupportedOperationException()

    override fun newUrlRequestBuilder(
        url: String,
        callback: UrlRequest.Callback,
        executor: Executor,
    ): UrlRequest.Builder = throw UnsupportedOperationException()
}

private class AdapterCronetBuilder(
    private val buildStream: () -> BidirectionalStream,
) : BidirectionalStream.Builder() {
    override fun setHttpMethod(method: String): BidirectionalStream.Builder = this

    override fun addHeader(
        header: String,
        value: String,
    ): BidirectionalStream.Builder = this

    override fun setPriority(priority: Int): BidirectionalStream.Builder = this

    override fun delayRequestHeadersUntilFirstFlush(delay: Boolean): BidirectionalStream.Builder = this

    override fun build(): BidirectionalStream = buildStream()
}

private class AdapterCronetStream(
    private val callback: BidirectionalStream.Callback,
    val callbackExecutor: Executor,
) : BidirectionalStream() {
    var cancelCalls = 0
    var writeCompletions = 0
    private var done = false

    override fun start() {
        callbackExecutor.execute { callback.onStreamReady(this) }
    }

    override fun read(buffer: ByteBuffer) = Unit

    override fun write(
        buffer: ByteBuffer,
        endOfStream: Boolean,
    ) {
        callbackExecutor.execute {
            buffer.position(buffer.limit())
            writeCompletions++
            callback.onWriteCompleted(this, null, buffer, endOfStream)
        }
    }

    override fun flush() = Unit

    /** Delivers valid response headers whose negotiated protocol is [negotiated], as Cronet does. */
    fun respond(negotiated: String) {
        val delivered = CountDownLatch(1)
        callbackExecutor.execute {
            callback.onResponseHeadersReceived(this, FakeResponseInfo(negotiated))
            delivered.countDown()
        }
        assertTrue(delivered.await(5, TimeUnit.SECONDS))
    }

    override fun cancel() {
        cancelCalls++
        done = true
        callbackExecutor.execute { callback.onCanceled(this, null) }
    }

    override fun isDone(): Boolean = done
}

private class FakeResponseInfo(
    private val negotiated: String,
) : UrlResponseInfo() {
    override fun getHttpStatusCode(): Int = 200

    override fun getReceivedByteCount(): Long = 0

    override fun getHttpStatusText(): String = "OK"

    override fun getNegotiatedProtocol(): String = negotiated

    override fun getProxyServer(): String = ""

    override fun getUrl(): String = "https://example.com/trevrpc"

    override fun getAllHeadersAsList(): List<Map.Entry<String, String>> =
        listOf(AbstractMap.SimpleEntry("content-type", TREV_RPC_CONTENT_TYPE))

    override fun getUrlChain(): List<String> = listOf(url)

    override fun getAllHeaders(): Map<String, List<String>> = mapOf("content-type" to listOf(TREV_RPC_CONTENT_TYPE))

    override fun wasCached(): Boolean = false
}
