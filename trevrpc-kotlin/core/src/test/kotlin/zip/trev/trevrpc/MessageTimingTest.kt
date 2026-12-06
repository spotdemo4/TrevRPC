package zip.trev.trevrpc

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class MessageTimingTest {
    private val strings = MessageCodec<String>(String::encodeToByteArray, ByteArray::decodeToString)
    private val vectors = zstdVectors()
    private val compressible = vectors.getValue("ok.small.message")

    /** The frames of the streams below: what comes before a message is not part of its timing. */
    private class Layout(
        val stream: ByteArray,
        /** The [start, end) offsets of every message frame, in order. */
        val messages: List<IntRange>,
    )

    private fun layout(): Layout {
        val frames =
            listOf(
                20L to byteArrayOf(1, 2, 3), // unknown, skipped
                FrameType.HEADERS to WireCodec.encode(RpcHeaders()),
                FrameType.MESSAGE to "first".encodeToByteArray(),
                20L to ByteArray(9), // unknown, between two messages
                FrameType.MESSAGE to byteArrayOf(), // empty payload
                FrameType.ZSTD_MESSAGE to ByteArray(300) { it.toByte() }, // the decoder does not parse it
                FrameType.ZSTD_STREAM_MESSAGE to byteArrayOf(2, 7, 7),
                FrameType.STATUS to WireCodec.encode(RpcStatus.fromStatus(Status.ok())),
            )
        val messageTypes = setOf(FrameType.MESSAGE, FrameType.ZSTD_MESSAGE, FrameType.ZSTD_STREAM_MESSAGE)
        var offset = 0
        val messages = mutableListOf<IntRange>()
        val encoded =
            frames.map { (type, payload) ->
                encodeFrame(type, payload).also {
                    if (type in messageTypes) messages += offset until offset + it.size
                    offset += it.size
                }
            }
        return Layout(encoded.reduce(ByteArray::plus), messages)
    }

    @Test
    fun `every message is timed by the reads that brought its first and last bytes, wherever the reads split`() {
        val layout = layout()
        val stream = layout.stream
        for (split in 0..stream.size) {
            val decoder = FrameDecoder(timed = true)
            val frames =
                decoder.feed(stream.copyOfRange(0, split), at = 1_000) + decoder.feed(stream.copyOfRange(split, stream.size), at = 5_000)
            decoder.finish()

            val timed = frames.filter { it.timing != null }
            assertEquals(layout.messages.size, timed.size, "split $split")
            assertEquals(
                listOf(FrameType.MESSAGE, FrameType.MESSAGE, FrameType.ZSTD_MESSAGE, FrameType.ZSTD_STREAM_MESSAGE),
                timed.map { it.type },
                "only message frames are timed",
            )
            layout.messages.zip(timed).forEach { (range, frame) ->
                val start = range.first
                val end = range.last + 1
                // The first byte came from the read that holds it, and that read ended at firstEnd.
                val firstRead = if (start < split) 1_000L else 5_000L
                val firstEnd = if (start < split) split else stream.size
                val lastRead = if (end - 1 < split) 1_000L else 5_000L
                val expected = MessageTiming(firstRead, lastRead, end - start, maxOf(0, end - firstEnd))
                assertEquals(expected, frame.timing, "split $split, frame at $start")
            }
        }
    }

    @Test
    fun `a message that came in one read has equal times and no later bytes`() {
        val frame = encodeFrame(FrameType.MESSAGE, "hello".encodeToByteArray())
        val decoder = FrameDecoder(timed = true)
        // The frame starts in the middle of a read that brought the unknown frame before it too.
        val timing = decoder.feed(encodeFrame(20, byteArrayOf(9)) + frame, at = 42).single().timing
        assertEquals(MessageTiming(42, 42, frame.size, 0), timing)
    }

    @Test
    fun `a message read byte by byte takes its time from the first and last byte`() {
        val frame = encodeFrame(FrameType.MESSAGE, "hello".encodeToByteArray())
        val decoder = FrameDecoder(timed = true)
        val frames = frame.indices.flatMap { decoder.feed(byteArrayOf(frame[it]), at = 100L + it) }
        assertEquals(MessageTiming(100, 100L + frame.size - 1, frame.size, frame.size - 1), frames.single().timing)
    }

    @Test
    fun `an untimed decoder gives no timing and ignores the times`() {
        val stream = layout().stream
        val frames = FrameDecoder().feed(stream, at = 7)
        assertTrue(frames.isNotEmpty())
        assertTrue(frames.all { it.timing == null })
    }

    @Test
    fun `decoding a response frame keeps its timing on every kind of message`() {
        val timing = MessageTiming(1, 2, 3, 4)
        val streamPayload = QuicVarint.encode(5) + byteArrayOf(1, 2, 3)
        val zstdPayload = checkNotNull(ZstdCodec(null, 1).compress(vectors.getValue("plain.records.message")))
        listOf(
            Frame(FrameType.MESSAGE, "x".encodeToByteArray(), timing),
            Frame(FrameType.ZSTD_MESSAGE, zstdPayload, timing),
            Frame(FrameType.ZSTD_STREAM_MESSAGE, streamPayload, timing),
        ).forEach { frame ->
            val decoded = WireCodec.decodeResponseFrame(frame) as ResponseFrame.Message
            assertEquals(timing, decoded.timing, "type ${frame.type}")
        }
        assertNull((WireCodec.decodeResponseFrame(Frame(FrameType.MESSAGE, byteArrayOf())) as ResponseFrame.Message).timing)
    }

    @Test
    fun `a call that opted in gets each message's timing, compressed or not, and the plain receive ignores it`() =
        runBlocking {
            val dictionary = Dictionary(vectors.getValue("dict.d1.dictionary"), listOf("test.Request", "test.Response"))
            val info = DictionaryInfo(1u, vectors.getValue("dict.d1.fingerprint"))
            val transport = ScriptedTransport(Compression(listOf(dictionary)))
            val first = MessageTiming(10, 20, 8, 5)
            val second = MessageTiming(30, 30, 25, 0)
            val payload = checkNotNull(ConfiguredDictionary(vectors.getValue("dict.d1.dictionary"), 1).codec.compress(compressible))
            transport.respond(
                ResponseFrame.Answer(listOf(info)),
                ResponseFrame.Message("one".encodeToByteArray(), null, null, first),
                WireCodec.decodeResponseFrame(Frame(FrameType.ZSTD_MESSAGE, payload, second)),
                ResponseFrame.Message("three".encodeToByteArray(), null, null, MessageTiming(40, 50, 7, 1)),
                ResponseFrame.Status(Status.ok()),
            )
            val codec = MessageCodec(ByteArray::copyOf, ByteArray::copyOf, "test.Response")
            val call =
                Client(transport).openServerStreaming(
                    "/svc/m",
                    byteArrayOf(),
                    MessageCodec(ByteArray::copyOf, ByteArray::copyOf, "test.Request"),
                    codec,
                    CallOptions(messageTiming = true),
                )
            val plain = call.receiveTimed()
            assertEquals("one", plain?.message?.decodeToString())
            assertEquals(first, plain?.timing)
            val compressed = call.receiveTimed()
            assertArrayEquals(compressible, compressed?.message)
            assertEquals(second, compressed?.timing, "the timing is that of the compressed frame as it arrived")
            // The plain receive returns the message and drops its timing.
            assertEquals("three", call.receive()?.decodeToString())
            assertNull(call.receiveTimed())
            assertNull(call.receive())
        }

    @Test
    fun `a call that did not opt in gets no timing, whatever the transport recorded`() =
        runBlocking {
            val transport = ScriptedTransport(null)
            transport.respond(
                ResponseFrame.Message("one".encodeToByteArray(), null, null, MessageTiming(1, 2, 3, 4)),
                ResponseFrame.Message("two".encodeToByteArray()),
                ResponseFrame.Status(Status.ok()),
            )
            val call = Client(transport).openServerStreaming("/svc/m", "x", strings, strings)
            assertEquals(TimedMessage("one", null), call.receiveTimed())
            assertEquals(TimedMessage("two", null), call.receiveTimed())
            assertNull(call.receiveTimed())
            assertFalse(transport.requests.single().timeMessages)
        }

    @Test
    fun `a timed receive of a message the headers read ahead keeps its timing`() =
        runBlocking {
            val transport = ScriptedTransport(null)
            val timing = MessageTiming(5, 6, 7, 1)
            transport.respond(
                ResponseFrame.Message("one".encodeToByteArray(), null, null, timing),
                ResponseFrame.Status(Status.ok()),
            )
            val call = Client(transport).openServerStreaming("/svc/m", "x", strings, strings, CallOptions(messageTiming = true))
            // The message is the first known frame, so headers() reads it ahead.
            call.headers()
            assertEquals(TimedMessage("one", timing), call.receiveTimed())
            assertNull(call.receiveTimed())
        }

    @Test
    fun `bidirectional calls time their responses too`() =
        runBlocking {
            val transport = ScriptedTransport(null)
            val timing = MessageTiming(5, 6, 7, 1)
            transport.respond(ResponseFrame.Message("one".encodeToByteArray(), null, null, timing), ResponseFrame.Status(Status.ok()))
            val call = Client(transport).openBidirectionalStreaming("/svc/m", strings, strings, CallOptions(messageTiming = true))
            call.closeSend()
            assertEquals(TimedMessage("one", timing), call.receiveTimed())
            assertNull(call.receiveTimed())
        }

    @Test
    fun `the option reaches the transport on server-streaming and bidirectional calls only`() =
        runBlocking {
            val options = CallOptions(messageTiming = true)

            suspend fun requestOf(open: suspend (Client) -> Unit): RpcRequest {
                // A transport serves one call: a finished call closes its response.
                val transport = ScriptedTransport(null)
                transport.respond(ResponseFrame.Message("r".encodeToByteArray()), ResponseFrame.Status(Status.ok()))
                open(Client(transport))
                return transport.requests.single()
            }

            val unary = requestOf { assertEquals("r", it.unary("/svc/unary", "x", strings, strings, options)) }
            val upload = requestOf { assertEquals("r", it.openClientStreaming("/svc/up", strings, strings, options).receive()) }
            val down = requestOf { it.openServerStreaming("/svc/down", "x", strings, strings, options).close() }
            val bidi = requestOf { it.openBidirectionalStreaming("/svc/bidi", strings, strings, options).close() }

            assertEquals(listOf(false, false, true, true), listOf(unary, upload, down, bidi).map { it.timeMessages })
            // The request does not carry it on the wire.
            assertFalse(WireCodec.decodeRequest(WireCodec.encode(bidi)).timeMessages)
        }
}
