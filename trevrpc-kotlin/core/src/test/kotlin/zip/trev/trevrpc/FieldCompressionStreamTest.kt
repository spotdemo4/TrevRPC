package zip.trev.trevrpc

import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import kotlin.random.Random
import kotlin.time.Duration.Companion.seconds

class FieldCompressionStreamTest {
    private val vectors = fieldVectors()
    private val requests = MessageCodec(ByteArray::copyOf, ByteArray::copyOf, "test.Request")
    private val responses = MessageCodec(ByteArray::copyOf, ByteArray::copyOf, "test.Response")

    /** Messages of one direction that field compression shrinks: the same fields with a clock and a counter. */
    private fun sample(i: Int): ByteArray =
        lengthDelimited(1, "AAPL".encodeToByteArray()) +
            varintField(2, 1_790_000_000_000L + i * 1000L) +
            doubleField(3, (10_000 + i % 7) / 100.0) +
            lengthDelimited(4, lengthDelimited(1, "host".encodeToByteArray()) + lengthDelimited(2, "web-01".encodeToByteArray()))

    private fun frame(
        type: Long,
        payload: ByteArray,
    ): ResponseFrame.Message = WireCodec.decodeResponseFrame(Frame(type, payload)) as ResponseFrame.Message

    /** What a server's side of a request direction does: it decodes the frames a client sent, in order, as [CallStreams] does responses. */
    private fun receiver(compression: Compression?): CallStreams =
        checkNotNull(CallStreams.open(compression, StreamCompressionBudget(), CompressStream.RESPONSES, null))

    private fun CallStreams.decode(sent: Pair<Long, ByteArray>): ByteArray =
        if (sent.first == FrameType.MESSAGE) sent.second else inflate(frame(sent.first, sent.second), DEFAULT_MAX_FRAME_SIZE).body

    private fun inflateFails(
        streams: CallStreams,
        message: ResponseFrame.Message,
        maxSize: Int = DEFAULT_MAX_FRAME_SIZE,
    ): Code = assertThrows(TrevRpcException::class.java) { streams.inflate(message, maxSize) }.status.code

    // -----------------------------------------------------------------------
    // The wire
    // -----------------------------------------------------------------------

    @Test
    fun `the field_compression fields of REQUEST (12) and ANSWER (5) have the other runtimes' bytes`() {
        val request = RpcRequest("/svc/m", streamCompression = StreamCompression.ENABLED, fieldCompression = true)
        val payload = hexBytes("0a062f7376632f6d" + "4001" + "6001")
        assertArrayEquals(payload, WireCodec.encode(request))
        assertEquals(request, WireCodec.decodeRequest(payload))
        // Without the field, a REQUEST and an ANSWER are what they were.
        assertArrayEquals(hexBytes("0a062f7376632f6d4001"), WireCodec.encode(request.copy(fieldCompression = false)))
        val answer = RpcAnswer(streamCompression = true, fieldCompression = true)
        assertArrayEquals(hexBytes("10012801"), WireCodec.encode(answer))
        assertEquals(answer, WireCodec.decodeAnswer(hexBytes("1001" + "2801")))
        assertFalse(WireCodec.decodeAnswer(hexBytes("1001")).fieldCompression)
        val frame = WireCodec.decodeResponseFrame(Frame(FrameType.ANSWER, hexBytes("2801"))) as ResponseFrame.Answer
        assertTrue(frame.fieldCompression)
        assertFalse(frame.streamCompression)
    }

    @Test
    fun `field frames are known frames that count as messages`() {
        assertEquals(10L, FrameType.FIELD_MESSAGE)
        assertEquals(11L, FrameType.ZSTD_FIELD_MESSAGE)
        assertTrue(FrameType.isKnown(FrameType.FIELD_MESSAGE) && FrameType.isKnown(FrameType.ZSTD_FIELD_MESSAGE))
        assertFalse(FrameType.isKnown(12))
        val (payloads, _) = fieldSequence(vectors, "fields.quote")
        val wire = payloads.take(3).fold(ByteArray(0)) { all, payload -> all + encodeMessageFrame(FrameType.FIELD_MESSAGE, payload) }
        // Whatever the chunking, a timed decoder yields the frames, each with the timing of its arrival.
        for (chunk in listOf(1, 2, 5, wire.size)) {
            val decoder = FrameDecoder(timed = true)
            val frames = wire.toList().chunked(chunk).flatMapIndexed { i, bytes -> decoder.feed(bytes.toByteArray(), i.toLong()) }
            assertEquals(List(3) { FrameType.FIELD_MESSAGE }, frames.map { it.type }, "chunks of $chunk")
            frames.forEachIndexed { i, frame ->
                assertArrayEquals(payloads[i], frame.payload)
                assertNotNull(frame.timing, "a field message frame is timed")
            }
        }
        // A ZSTD_FIELD_MESSAGE counts at the size it declares, like a ZSTD_STREAM_MESSAGE.
        val zstdPayload = fieldSequence(vectors, "zfields.quote").first[0]
        assertThrows(TrevRpcException::class.java) { encodeMessageFrame(FrameType.ZSTD_FIELD_MESSAGE, zstdPayload, 1) }
        assertArrayEquals(
            encodeFrame(FrameType.ZSTD_FIELD_MESSAGE, zstdPayload),
            encodeMessageFrame(FrameType.ZSTD_FIELD_MESSAGE, zstdPayload),
        )
        assertThrows(TrevRpcException::class.java) { encodeMessageFrame(FrameType.FIELD_MESSAGE, ByteArray(9), 8) }
        // The reader of responses keeps a FIELD_MESSAGE as it is, and splits a ZSTD_FIELD_MESSAGE like a ZSTD_STREAM_MESSAGE.
        val field = frame(FrameType.FIELD_MESSAGE, payloads[0])
        assertTrue(field.compressed && field.fields)
        assertArrayEquals(payloads[0], field.body)
        val zstd = frame(FrameType.ZSTD_FIELD_MESSAGE, zstdPayload)
        assertTrue(zstd.compressed && zstd.fields)
        assertEquals(QuicVarint.decode(zstdPayload).toInt(), zstd.streamSize)
        assertEquals(
            Code.RESOURCE_EXHAUSTED,
            assertThrows(TrevRpcException::class.java) {
                WireCodec.decodeResponseFrame(Frame(FrameType.ZSTD_FIELD_MESSAGE, zstdPayload), maxFrameSize = 1)
            }.status.code,
        )
        assertEquals(
            Code.INTERNAL,
            assertThrows(TrevRpcException::class.java) { WireCodec.decodeResponseFrame(Frame(FrameType.ZSTD_FIELD_MESSAGE, ByteArray(0))) }
                .status.code,
        )
    }

    // -----------------------------------------------------------------------
    // Receiving
    // -----------------------------------------------------------------------

    @Test
    fun `receivers decode every golden sequence in order`() {
        val zstd = Compression(emptyList())
        for ((kind, type) in listOf("fields" to FrameType.FIELD_MESSAGE, "zfields" to FrameType.ZSTD_FIELD_MESSAGE)) {
            val names = fieldSequences(vectors, kind)
            assertTrue(names.isNotEmpty(), kind)
            for (name in names) {
                val streams = receiver(if (kind == "zfields") zstd else null)
                val (payloads, messages) = fieldSequence(vectors, "$kind.$name")
                payloads.forEachIndexed { i, payload ->
                    val received = streams.inflate(frame(type, payload), DEFAULT_MAX_FRAME_SIZE)
                    assertArrayEquals(messages[i], received.body, "$kind.$name.$i")
                }
                streams.close()
            }
        }
    }

    @Test
    fun `receivers reject every bad sequence at its last payload and then stop`() {
        val names = fieldSequences(vectors, "bad")
        assertTrue(names.size >= 12)
        for (name in names) {
            val streams = receiver(null)
            val (payloads, _) = fieldSequence(vectors, "bad.$name")
            for (payload in payloads.dropLast(1)) streams.inflate(frame(FrameType.FIELD_MESSAGE, payload), DEFAULT_MAX_FRAME_SIZE)
            assertEquals(Code.INTERNAL, inflateFails(streams, frame(FrameType.FIELD_MESSAGE, payloads.last())), "bad.$name")
            // The direction cannot continue after a failure, valid payloads included.
            val (good, _) = fieldSequence(vectors, "fields.quote")
            assertEquals(Code.INTERNAL, inflateFails(streams, frame(FrameType.FIELD_MESSAGE, good[0])), "bad.$name then a valid one")
            streams.close()
        }
    }

    @Test
    fun `a field message past the limit is resource exhausted, and ends the direction`() {
        val (payloads, messages) = fieldSequence(vectors, "fields.nested")
        val limited = receiver(null)
        assertEquals(Code.RESOURCE_EXHAUSTED, inflateFails(limited, frame(FrameType.FIELD_MESSAGE, payloads[0]), messages[0].size - 1))
        assertEquals(Code.INTERNAL, inflateFails(limited, frame(FrameType.FIELD_MESSAGE, payloads[0])))
        limited.close()
        val enough = receiver(null)
        assertArrayEquals(messages[0], enough.inflate(frame(FrameType.FIELD_MESSAGE, payloads[0]), messages[0].size).body)
        enough.close()
        // A ZSTD_FIELD_MESSAGE's declared size is checked before it is decompressed.
        val zstdPayload = fieldSequence(vectors, "zfields.quote").first[0]
        val zstd = receiver(Compression(emptyList()))
        assertEquals(Code.RESOURCE_EXHAUSTED, inflateFails(zstd, frame(FrameType.ZSTD_FIELD_MESSAGE, zstdPayload), 8))
        zstd.close()
    }

    @Test
    fun `a direction takes only the frames it enabled`() {
        val (fieldPayloads, _) = fieldSequence(vectors, "fields.quote")
        val (zstdPayloads, _) = fieldSequence(vectors, "zfields.quote")
        val zstd = Compression(emptyList())
        // Field compression alone takes no ZSTD_FIELD_MESSAGE.
        receiver(null).let { streams ->
            assertEquals(Code.INTERNAL, inflateFails(streams, frame(FrameType.ZSTD_FIELD_MESSAGE, zstdPayloads[0])))
            streams.close()
        }
        // With zstd, it takes both, sharing one field state: the golden FIELD_MESSAGE sequence and the ZSTD_FIELD_MESSAGE one are the same messages.
        receiver(zstd).let { streams ->
            streams.inflate(frame(FrameType.FIELD_MESSAGE, fieldPayloads[0]), DEFAULT_MAX_FRAME_SIZE)
            streams.inflate(frame(FrameType.FIELD_MESSAGE, fieldPayloads[1]), DEFAULT_MAX_FRAME_SIZE)
            streams.close()
        }
        // A call that offered zstd alone takes no field messages.
        val zstdOnly = StreamCompressionBudget(fieldCompression = false)
        checkNotNull(CallStreams.open(zstd, zstdOnly, CompressStream.RESPONSES, null)).let { streams ->
            assertFalse(streams.fieldOffer)
            assertEquals(Code.INTERNAL, inflateFails(streams, frame(FrameType.FIELD_MESSAGE, fieldPayloads[0])))
            streams.close()
        }
        // Once closed, a direction takes nothing.
        receiver(null).let { streams ->
            streams.close()
            assertEquals(Code.INTERNAL, inflateFails(streams, frame(FrameType.FIELD_MESSAGE, fieldPayloads[0])))
        }
    }

    // -----------------------------------------------------------------------
    // Offers
    // -----------------------------------------------------------------------

    private class Offer(
        val name: String,
        val kind: RpcKind,
        val directions: CompressStream,
        val bytes: Long = DEFAULT_STREAM_COMPRESSION_MEMORY,
        val fieldsOn: Boolean = true,
        val zstd: Boolean = true,
        val offers: Boolean,
        val decodes: Boolean,
        val encodes: Boolean,
    )

    @Test
    fun `calls offer field compression for the directions they would stream-compress`() {
        val stepAndDecoder = FIELD_DECODER_MEMORY + FIELD_RESERVATION_STEP
        for (
        offer in
        listOf(
            Offer("reliable", RpcKind.BIDIRECTIONAL_STREAMING, CompressStream.BOTH, offers = true, decodes = true, encodes = true),
            Offer(
                "without zstd",
                RpcKind.BIDIRECTIONAL_STREAMING,
                CompressStream.BOTH,
                zstd = false,
                offers = true,
                decodes = true,
                encodes = true,
            ),
            Offer(
                "fields off",
                RpcKind.BIDIRECTIONAL_STREAMING,
                CompressStream.BOTH,
                fieldsOn = false,
                offers = false,
                decodes = false,
                encodes = false,
            ),
            // A call whose responses stream offers only with a decoder for them: the server's route may send them
            // field-compressed whatever this side leaves out.
            Offer(
                "responses not allowed",
                RpcKind.BIDIRECTIONAL_STREAMING,
                CompressStream.REQUESTS,
                offers = false,
                decodes = false,
                encodes = false,
            ),
            // A call whose responses do not stream has none to decode, and offers for its requests.
            Offer("upload", RpcKind.CLIENT_STREAMING, CompressStream.REQUESTS, offers = true, decodes = false, encodes = true),
            Offer("download", RpcKind.SERVER_STREAMING, CompressStream.RESPONSES, offers = true, decodes = true, encodes = false),
            Offer(
                "responses of an upload do not stream",
                RpcKind.CLIENT_STREAMING,
                CompressStream.RESPONSES,
                offers = false,
                decodes = false,
                encodes = false,
            ),
            // Without room for the decoder of the responses the call offers none, as it cannot decode what the server would send.
            Offer(
                "no room for the decoder",
                RpcKind.BIDIRECTIONAL_STREAMING,
                CompressStream.BOTH,
                FIELD_DECODER_MEMORY - 1,
                zstd = false,
                offers = false,
                decodes = false,
                encodes = false,
            ),
            // Without room for the first step of the encoder of the requests it still decodes the responses, and offers for them.
            Offer(
                "no room for the encoder",
                RpcKind.BIDIRECTIONAL_STREAMING,
                CompressStream.BOTH,
                stepAndDecoder - 1,
                zstd = false,
                offers = true,
                decodes = true,
                encodes = false,
            ),
            Offer(
                "no room for the encoder of an upload",
                RpcKind.CLIENT_STREAMING,
                CompressStream.REQUESTS,
                FIELD_RESERVATION_STEP - 1,
                offers = false,
                decodes = false,
                encodes = false,
            ),
            Offer("off", RpcKind.BIDIRECTIONAL_STREAMING, CompressStream.BOTH, 0, offers = false, decodes = false, encodes = false),
        )
        ) {
            val budget = StreamCompressionBudget(offer.bytes, offer.fieldsOn)
            val compression = if (offer.zstd) Compression(emptyList()) else null
            val streams =
                CallStreams.open(
                    compression,
                    budget,
                    offer.directions.effective(offer.kind),
                    null,
                    streamsResponses = offer.kind.streamsResponses,
                )
            assertEquals(offer.offers, streams?.fieldOffer ?: false, "${offer.name}: offers field compression")
            if (streams == null) {
                // Nothing is held, whatever was reserved on the way.
                assertNotNull(budget.reserve(offer.bytes), "${offer.name}: nothing is held")
                continue
            }
            // What the call decodes: field messages on its responses.
            val field = fieldSequence(vectors, "fields.quote").first[0]
            val decodes = runCatching { streams.inflate(frame(FrameType.FIELD_MESSAGE, field), DEFAULT_MAX_FRAME_SIZE) }.isSuccess
            assertEquals(offer.decodes, decodes, "${offer.name}: decodes field messages")
            // What it encodes: the ANSWER enables it, and the direction is not enabled before.
            val message = sample(0)
            assertNull(streams.encodeRequest(message), "${offer.name}: no field-compressed request before the ANSWER")
            streams.learn(accepted = false, fieldsAccepted = true)
            val encoded = streams.encodeRequest(message)
            assertEquals(offer.encodes, encoded != null, "${offer.name}: encodes field messages")
            if (encoded != null) assertEquals(FrameType.FIELD_MESSAGE, encoded.type, offer.name)
            streams.close()
            assertNotNull(budget.reserve(offer.bytes), "${offer.name}: every reservation is released when the call ends")
        }
    }

    @Test
    fun `a call without zstd offers nothing when field compression is off or has no budget`() {
        assertNull(CallStreams.open(null, StreamCompressionBudget(fieldCompression = false), CompressStream.BOTH, null))
        assertNull(CallStreams.open(null, null, CompressStream.BOTH, null))
        assertNull(CallStreams.open(null, StreamCompressionBudget(), CompressStream.NONE, null))
    }

    // -----------------------------------------------------------------------
    // Whole calls
    // -----------------------------------------------------------------------

    @Test
    fun `a call without zstd offers field compression, decodes responses and sends requests once answered`() =
        runBlocking<Unit> {
            val budget = StreamCompressionBudget()
            val transport = ScriptedTransport(null, budget)
            val call = Client(transport).openBidirectionalStreaming("/svc/m", requests, responses, compressStream = CompressStream.BOTH)
            val request = transport.requests.single()
            assertTrue(request.fieldCompression)
            assertEquals(StreamCompression.NONE, request.streamCompression, "no zstd configured, none offered")
            val messages = (0 until 6).map(::sample)
            // Field-compressed requests are never optimistic: they wait for the ANSWER.
            call.send(messages[0])
            call.send(messages[1])
            transport.respond(ResponseFrame.Answer(fieldCompression = true), ResponseFrame.Headers())
            call.headers()
            messages.drop(2).forEach { call.send(it) }
            assertEquals(List(2) { FrameType.MESSAGE } + List(4) { FrameType.FIELD_MESSAGE }, transport.sent.map { it.first })
            // The server's side decodes them in order, from a state that starts empty.
            val server = receiver(null)
            transport.sent
                .drop(2)
                .zip(messages.drop(2))
                .forEach { (sent, message) -> assertArrayEquals(message, server.decode(sent)) }
            server.close()

            // Responses are field-compressed from the first.
            val encoder = FieldEncoder()
            for (message in messages) {
                transport.respond(frame(FrameType.FIELD_MESSAGE, checkNotNull(encoder.encode(message))))
                assertArrayEquals(message, call.receive())
            }
            // No zstd was offered, so a ZSTD_FIELD_MESSAGE is not valid.
            transport.respond(frame(FrameType.ZSTD_FIELD_MESSAGE, fieldSequence(vectors, "zfields.quote").first[0]))
            assertEquals(Code.INTERNAL, assertThrows(TrevRpcException::class.java) { runBlocking { call.receive() } }.status.code)
            call.close()
            assertNotNull(budget.reserve(budget.bytes), "every reservation is released when the call ends")
        }

    @Test
    fun `a call that offers field compression for requests alone decodes no field messages`() =
        runBlocking<Unit> {
            val transport = ScriptedTransport(null, StreamCompressionBudget())
            val call = Client(transport).openClientStreaming("/svc/m", requests, responses, compressStream = CompressStream.REQUESTS)
            assertTrue(transport.requests.single().fieldCompression, "an upload's responses do not stream, so nothing is left to decode")
            call.close()
            // A call whose responses stream, with only its requests allowed, could not decode what the server sends.
            val other = ScriptedTransport(null, StreamCompressionBudget())
            val bidi = Client(other).openBidirectionalStreaming("/svc/m", requests, responses, compressStream = CompressStream.REQUESTS)
            assertFalse(other.requests.single().fieldCompression)
            other.respond(frame(FrameType.FIELD_MESSAGE, fieldSequence(vectors, "fields.quote").first[0]))
            assertEquals(Code.INTERNAL, assertThrows(TrevRpcException::class.java) { runBlocking { bidi.receive() } }.status.code)
            bidi.close()
        }

    @Test
    fun `calls that allow no stream compression offer no field compression`() =
        runBlocking<Unit> {
            val transport = ScriptedTransport(null, StreamCompressionBudget())
            Client(transport).openBidirectionalStreaming("/svc/m", requests, responses).close()
            assertFalse(transport.requests.last().fieldCompression)
            // A unary call streams nothing.
            val unary = ScriptedTransport(Compression(emptyList()), StreamCompressionBudget())
            unary.respond(ResponseFrame.Message(sample(0)), ResponseFrame.Status(Status.ok()))
            Client(unary).unary("/svc/m", sample(0), requests, responses)
            assertFalse(unary.requests.single().fieldCompression)
            // A channel with no budget, or a budget of zero, offers nothing either.
            for (budget in listOf(null, StreamCompressionBudget(0))) {
                val off = ScriptedTransport(null, budget)
                Client(off).openBidirectionalStreaming("/svc/m", requests, responses, compressStream = CompressStream.BOTH).close()
                assertFalse(off.requests.single().fieldCompression)
            }
            // The channel's option turns field compression off, and leaves zstd alone.
            val noFields = ScriptedTransport(Compression(emptyList()), StreamCompressionBudget(fieldCompression = false))
            Client(noFields).openBidirectionalStreaming("/svc/m", requests, responses, compressStream = CompressStream.BOTH).close()
            assertFalse(noFields.requests.single().fieldCompression)
            assertEquals(StreamCompression.OPTIMISTIC, noFields.requests.single().streamCompression)
        }

    @Test
    fun `with zstd, requests go through the zstd context as ZSTD_FIELD_MESSAGE from the third message`() =
        runBlocking<Unit> {
            val compression = Compression(emptyList())
            val budget = StreamCompressionBudget()
            // As after a refusal: the call waits for the answer.
            budget.optimistic = false
            val transport = ScriptedTransport(compression, budget)
            val call = Client(transport).openBidirectionalStreaming("/svc/m", requests, responses, compressStream = CompressStream.BOTH)
            assertEquals(StreamCompression.ENABLED, transport.requests.single().streamCompression)
            assertTrue(transport.requests.single().fieldCompression)
            val messages = (0 until 8).map(::sample)
            call.send(messages[0])
            call.send(messages[1])
            transport.respond(ResponseFrame.Answer(streamCompression = true, fieldCompression = true), ResponseFrame.Headers())
            call.headers()
            messages.drop(2).forEach { call.send(it) }
            val types = transport.sent.map { it.first }
            assertEquals(listOf(FrameType.MESSAGE, FrameType.MESSAGE), types.take(2))
            // The third message starts the zstd context, and the gate keeps it on while it saves bytes.
            assertEquals(FrameType.ZSTD_FIELD_MESSAGE, types[2])
            assertTrue(types.drop(2).all { it == FrameType.FIELD_MESSAGE || it == FrameType.ZSTD_FIELD_MESSAGE }, "$types")
            val server = receiver(compression)
            transport.sent
                .drop(2)
                .zip(messages.drop(2))
                .forEach { (sent, message) -> assertArrayEquals(message, server.decode(sent)) }
            server.close()

            // Responses: FIELD_MESSAGE, then ZSTD_FIELD_MESSAGE through the response context, from the same field state.
            val encoder = FieldEncoder()
            val zstd = ZstdStreamEncoder(1, null)
            messages.forEachIndexed { i, message ->
                val fields = checkNotNull(encoder.encode(message))
                transport.respond(
                    if (i < 2) {
                        frame(FrameType.FIELD_MESSAGE, fields)
                    } else {
                        frame(FrameType.ZSTD_FIELD_MESSAGE, QuicVarint.encode(fields.size.toLong()) + zstd.compress(fields))
                    },
                )
                assertArrayEquals(message, call.receive(), "response $i")
            }
            zstd.close()
            call.close()
            assertNotNull(budget.reserve(budget.bytes), "every reservation is released when the call ends")
        }

    @Test
    fun `an answer that accepts only one of them enables only that one`() =
        runBlocking<Unit> {
            val compression = Compression(emptyList())
            val messages = (0 until 5).map(::sample)
            for (
            (answer, expected) in
            listOf(
                ResponseFrame.Answer(streamCompression = true) to
                    List(2) { FrameType.MESSAGE } + List(3) { FrameType.ZSTD_STREAM_MESSAGE },
                ResponseFrame.Answer(fieldCompression = true) to List(2) { FrameType.MESSAGE } + List(3) { FrameType.FIELD_MESSAGE },
                ResponseFrame.Answer() to List(5) { FrameType.MESSAGE },
            )
            ) {
                val budget = StreamCompressionBudget()
                budget.optimistic = false
                val transport = ScriptedTransport(compression, budget)
                val call = Client(transport).openBidirectionalStreaming("/svc/m", requests, responses, compressStream = CompressStream.BOTH)
                call.send(messages[0])
                call.send(messages[1])
                transport.respond(answer, ResponseFrame.Headers())
                call.headers()
                messages.drop(2).forEach { call.send(it) }
                assertEquals(expected, transport.sent.map { it.first })
                call.close()
            }
        }

    @Test
    fun `an optimistic call still compresses with zstd before the answer, and field compression waits for it`() =
        runBlocking<Unit> {
            val compression = Compression(emptyList())
            val transport = ScriptedTransport(compression, StreamCompressionBudget())
            val call = Client(transport).openBidirectionalStreaming("/svc/m", requests, responses, compressStream = CompressStream.BOTH)
            assertEquals(StreamCompression.OPTIMISTIC, transport.requests.single().streamCompression)
            assertTrue(transport.requests.single().fieldCompression)
            val messages = (0 until 8).map(::sample)
            messages.take(5).forEach { call.send(it) }
            assertEquals(List(2) { FrameType.MESSAGE } + List(3) { FrameType.ZSTD_STREAM_MESSAGE }, transport.sent.map { it.first })
            transport.respond(ResponseFrame.Answer(streamCompression = true, fieldCompression = true), ResponseFrame.Headers())
            call.headers()
            messages.drop(5).forEach { call.send(it) }
            val after = transport.sent.drop(5)
            assertTrue(
                after.all { it.first == FrameType.FIELD_MESSAGE || it.first == FrameType.ZSTD_FIELD_MESSAGE },
                "${after.map { it.first }}",
            )
            // The server decodes the messages in order: the ZSTD_STREAM_MESSAGE ones, then the field-compressed ones from an empty field state.
            val server = receiver(compression)
            transport.sent
                .drop(2)
                .zip(messages.drop(2))
                .forEach { (sent, message) -> assertArrayEquals(message, server.decode(sent)) }
            server.close()
            call.close()
        }

    @Test
    fun `a request direction that cannot grow its reservation stops and gives its memory back`() =
        runBlocking<Unit> {
            // Sixteen string fields of random values: their tables grow past the first step.
            val rng = Random(9)

            fun randomMessage(): ByteArray =
                (1L..16L).fold(ByteArray(0)) { message, field -> message + lengthDelimited(field, rng.nextBytes(60)) }
            for ((bytes, stops) in listOf(40L * 1024 to true, 1L shl 20 to false)) {
                val budget = StreamCompressionBudget(bytes)
                val transport = ScriptedTransport(null, budget)
                val call = Client(transport).openClientStreaming("/svc/m", requests, responses, compressStream = CompressStream.REQUESTS)
                transport.respond(ResponseFrame.Answer(fieldCompression = true), ResponseFrame.Headers())
                call.headers()
                repeat(200) { call.send(randomMessage()) }
                val types = transport.sent.map { it.first }
                assertEquals(FrameType.FIELD_MESSAGE, types[0])
                val stopped = types.indexOf(FrameType.MESSAGE)
                if (stops) {
                    assertTrue(stopped > 0, "the sender never stopped")
                    assertTrue(types.drop(stopped).all { it == FrameType.MESSAGE }, "a field message after the sender stopped")
                    // A stopped sender holds nothing of the budget, with the call still open.
                    checkNotNull(budget.reserve(bytes)) { "a stopped sender still holds memory" }.release()
                } else {
                    assertEquals(-1, stopped, "the sender stopped at message $stopped with room to grow")
                    assertNull(budget.reserve(bytes), "the sender holds more than its first step")
                }
                call.close()
            }
        }

    @Test
    fun `a sender reserves in steps what its state holds`() {
        val budget = StreamCompressionBudget(1L shl 22)
        val reservation = checkNotNull(budget.reserve(FIELD_RESERVATION_STEP))
        val sender = FieldSender(reservation, DEFAULT_MAX_FRAME_SIZE)
        sender.enabled = true
        val rng = Random(3)
        repeat(100) {
            val message = (1L..16L).fold(ByteArray(0)) { all, field -> all + lengthDelimited(field, rng.nextBytes(60)) }
            checkNotNull(sender.encoder.encode(message))
            sender.cover()
            assertFalse(sender.stopped)
            val held = sender.encoder.held
            assertTrue(
                reservation.size >= held && reservation.size % FIELD_RESERVATION_STEP == 0L,
                "holds $held, reserves ${reservation.size}",
            )
        }
        assertTrue(reservation.size > FIELD_RESERVATION_STEP)
        sender.release()
        assertNotNull(budget.reserve(budget.bytes), "released")
        // Growing a released reservation fails, so a late cover cannot take memory back.
        assertFalse(reservation.grow(1))
    }

    @Test
    fun `a payload past the frame size stops the direction, since the receiver has not seen the message`() {
        val budget = StreamCompressionBudget()
        val streams =
            checkNotNull(CallStreams.open(null, budget, CompressStream.REQUESTS, null, maxFrameSize = 4, streamsResponses = false))
        streams.learn(accepted = false, fieldsAccepted = true)
        for (i in 0 until 3) {
            assertNull(streams.encodeRequest(lengthDelimited(1, ByteArray(3 + i) { 'x'.code.toByte() })), "message $i")
        }
        // Stopped, it holds nothing of the budget, and sends no more even a message that would fit.
        assertNotNull(budget.reserve(budget.bytes))
        assertNull(streams.encodeRequest(byteArrayOf()))
        streams.close()
    }

    @Test
    fun `the client takes the largest frame from its transport`() =
        runBlocking<Unit> {
            val transport = ScriptedTransport(null, StreamCompressionBudget(), maxFrameSize = 4)
            val call = Client(transport).openClientStreaming("/svc/m", requests, responses, compressStream = CompressStream.REQUESTS)
            transport.respond(ResponseFrame.Answer(fieldCompression = true), ResponseFrame.Headers())
            call.headers()
            repeat(3) { call.send(lengthDelimited(1, ByteArray(3 + it) { 'x'.code.toByte() })) }
            assertEquals(List(3) { FrameType.MESSAGE }, transport.sent.map { it.first })
            call.close()
        }

    @Test
    fun `messages the field encoder declines travel as the other frames do`() {
        val streams =
            checkNotNull(CallStreams.open(null, StreamCompressionBudget(), CompressStream.REQUESTS, null, streamsResponses = false))
        streams.learn(accepted = false, fieldsAccepted = true)
        val server = receiver(null)
        val types = mutableListOf<Long?>()
        // An overlong varint cannot be reproduced field by field; the state is as it was for the next message.
        for (message in listOf(sample(0), byteArrayOf(0x08, 0x81.toByte(), 0x00), sample(1))) {
            val encoded = streams.encodeRequest(message)
            types += encoded?.type
            if (encoded != null) assertArrayEquals(message, server.decode(encoded.type to encoded.payload))
        }
        assertEquals(listOf<Long?>(FrameType.FIELD_MESSAGE, null, FrameType.FIELD_MESSAGE), types)
        server.close()
        streams.close()
    }

    @Test
    fun `the gate tries zstd again every 32 messages`() {
        val gate = FieldGate()
        assertTrue(gate.compress(), "a new gate compresses")
        // Zstd that makes messages larger turns it off, and a probe tries it again.
        while (gate.savings > 0) gate.record(100, 104)
        var skipped = 0
        while (!gate.compress()) skipped++
        assertEquals(FIELD_PROBE_EVERY, skipped)
        // Savings turn it on, and it stays on while they last.
        gate.record(100, 20)
        repeat(10) {
            assertTrue(gate.compress(), "the gate is off while zstd saves bytes")
            gate.record(100, 20)
        }
    }

    @Test
    fun `random calls round trip with zstd gated on and off`() {
        val compression = Compression(emptyList())
        for (seed in 0 until 5) {
            val rng = Random(seed)
            val budget = StreamCompressionBudget()
            budget.optimistic = false
            val sender =
                checkNotNull(
                    CallStreams.open(compression, budget, CompressStream.REQUESTS, null, optimistic = false, streamsResponses = false),
                )
            sender.learn(accepted = true, fieldsAccepted = true)
            val server = receiver(compression)
            var fieldFrames = 0
            repeat(200) { i ->
                val message = randomFieldMessage(rng, 0)
                val encoded = sender.encodeRequest(message)
                val received =
                    if (encoded == null) {
                        message
                    } else {
                        if (encoded.type != FrameType.ZSTD_STREAM_MESSAGE) fieldFrames++
                        server.decode(encoded.type to encoded.payload)
                    }
                assertArrayEquals(message, received, "seed $seed, message $i")
            }
            assertTrue(fieldFrames > 100, "seed $seed: only $fieldFrames field frames")
            sender.close()
            server.close()
            assertNotNull(budget.reserve(budget.bytes), "seed $seed: budget holds memory")
        }
    }

    @Test
    fun `a response whose decoded size breaks the call's limit is resource exhausted`() =
        runBlocking<Unit> {
            val transport = ScriptedTransport(null, StreamCompressionBudget())
            val (payloads, messages) = fieldSequence(vectors, "fields.nested")
            val call =
                Client(transport).openServerStreaming(
                    "/svc/m",
                    sample(0),
                    requests,
                    responses,
                    CallOptions(maxResponseBodySize = messages[0].size - 1),
                    CompressStream.RESPONSES,
                )
            transport.respond(frame(FrameType.FIELD_MESSAGE, payloads[0]))
            assertEquals(Code.RESOURCE_EXHAUSTED, assertThrows(TrevRpcException::class.java) { runBlocking { call.receive() } }.status.code)
            call.close()
        }

    @Test
    fun `a refused optimistic call is replayed offering field compression again, from a fresh state`() =
        runBlocking<Unit> {
            val compression = Compression(emptyList())
            val budget = StreamCompressionBudget()
            val transport = MultiStreamTransport(compression, budget)
            val call = Client(transport).openClientStreaming("/svc/m", requests, responses, compressStream = CompressStream.REQUESTS)
            val refused = transport.opened.receive()
            assertTrue(refused.request.fieldCompression)
            assertEquals(StreamCompression.OPTIMISTIC, refused.request.streamCompression)
            val messages = (0 until 6).map(::sample)
            messages.take(4).forEach { call.send(it) }
            refused.respond(ResponseFrame.Status(Status.resourceExhausted("no memory"), refusedStreamCompression = true))

            val replayed = withTimeout(5.seconds) { transport.opened.receive() }
            assertEquals(StreamCompression.ENABLED, replayed.request.streamCompression)
            assertTrue(replayed.request.fieldCompression, "the replay offers field compression again")
            replayed.awaitSent(4)
            assertEquals(List(4) { FrameType.MESSAGE }, replayed.sent.map { it.first }, "the replay waits for the answer")
            replayed.respond(ResponseFrame.Answer(streamCompression = true, fieldCompression = true), ResponseFrame.Headers())
            call.headers()
            messages.drop(4).forEach { call.send(it) }
            call.closeSend()
            replayed.awaitFinished()
            val after = replayed.sent.drop(4)
            assertEquals(2, after.size)
            // The first field-compressed message of the replay decodes from a state that starts empty.
            val server = receiver(compression)
            after.zip(messages.drop(4)).forEach { (sent, message) -> assertArrayEquals(message, server.decode(sent)) }
            assertTrue(
                after.all { it.first == FrameType.FIELD_MESSAGE || it.first == FrameType.ZSTD_FIELD_MESSAGE },
                "${after.map { it.first }}",
            )
            server.close()
            replayed.respond(ResponseFrame.Message(messages[0]), ResponseFrame.Status(Status.ok()))
            assertArrayEquals(messages[0], call.receive())
            call.close()
            assertNotNull(budget.reserve(budget.bytes), "every reservation is released when the call ends")
        }
}
