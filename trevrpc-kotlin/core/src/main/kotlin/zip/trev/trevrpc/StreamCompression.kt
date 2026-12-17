package zip.trev.trevrpc

import java.util.concurrent.atomic.AtomicLong

/**
 * The streamed directions of a method that may use stream compression: one zstd context per
 * direction of a call, so later messages compress against earlier ones (ZSTD_STREAM_MESSAGE), and
 * field compression, which encodes each message field by field against the direction's earlier
 * ones (FIELD_MESSAGE and ZSTD_FIELD_MESSAGE; see [StreamCompressionBudget.fieldCompression]).
 * Generated clients pass it for methods whose schema sets `COMPRESSION_STREAM`, leaving out
 * directions that do not stream, that the schema marks unreliable, or whose message type has a field
 * marked `debug_redact`. A direction that does not stream is ignored.
 */
data class CompressStream(
    val requests: Boolean = false,
    val responses: Boolean = false,
) {
    val any: Boolean
        get() = requests || responses

    /** The directions that [kind] streams. */
    internal fun effective(kind: RpcKind): CompressStream =
        CompressStream(
            requests = requests && kind.streamsRequests,
            responses = responses && kind.streamsResponses,
        )

    companion object {
        val NONE = CompressStream()
        val REQUESTS = CompressStream(requests = true)
        val RESPONSES = CompressStream(responses = true)
        val BOTH = CompressStream(requests = true, responses = true)
    }
}

/** The default [StreamCompressionBudget] of a channel. */
const val DEFAULT_STREAM_COMPRESSION_MEMORY: Long = 64L * 1024 * 1024

/**
 * The memory a channel's stream-compressed calls may hold in zstd contexts and field compression
 * state, in [bytes]; 0 turns stream compression and field compression off. A call reserves a
 * decompressing context when it offers stream compression on a method whose responses stream, and a
 * compressing context when it starts compressing requests; a call that cannot reserve one falls
 * back to per-message compression. Field compression reserves the state that decodes a streamed
 * response direction up front, and the state that encodes a request direction as it grows, in steps
 * of 32 KiB; a call that cannot reserve the first does not offer it. The requests an optimistic
 * call keeps for its replay count against the budget too. Reservations end with the call.
 *
 * With [fieldCompression] false, calls never offer field compression, whatever the budget: zstd
 * stream compression is then all a call may use. Field compression needs no zstd, so a channel
 * without [Compression] still offers it.
 *
 * A channel talks to one origin, so the budget also remembers whether that server takes optimistic
 * calls: calls are optimistic until the server refuses one, and again once it answers one.
 */
class StreamCompressionBudget(
    val bytes: Long = DEFAULT_STREAM_COMPRESSION_MEMORY,
    val fieldCompression: Boolean = true,
) {
    private val available = AtomicLong(bytes)

    /** Whether calls compress requests optimistically: false from a refusal until the next answer. */
    @Volatile
    internal var optimistic = true

    init {
        require(bytes >= 0) { "stream compression memory must be non-negative" }
    }

    internal val enabled: Boolean
        get() = bytes > 0

    /** Takes [cost] bytes, or returns false if the budget does not have them. */
    private fun take(cost: Long): Boolean {
        while (true) {
            val current = available.get()
            if (current < cost) return false
            if (available.compareAndSet(current, current - cost)) return true
        }
    }

    /** Reserves [cost] bytes, or returns null if the budget does not have them. */
    internal fun reserve(cost: Long): Reservation? = if (take(cost)) Reservation(cost) else null

    /** Memory set aside for one context or one state; [release] returns it once. */
    internal inner class Reservation(
        cost: Long,
    ) {
        private var held = cost
        private var released = false

        /** The bytes the reservation holds, [grow]n included. */
        val size: Long
            @Synchronized get() = held

        /** Reserves [extra] more bytes, or returns false if the budget does not have them or the reservation was released. */
        @Synchronized
        fun grow(extra: Long): Boolean {
            if (released || !take(extra)) return false
            held += extra
            return true
        }

        @Synchronized
        fun release() {
            if (released) return
            released = true
            available.addAndGet(held)
        }
    }
}

/** libzstd's estimate of a decompressing context with a 64 KiB window. */
private const val STREAM_DECODER_COST = 358_184L

/**
 * libzstd's estimates of a compressing context with a 64 KiB window, by level from 1 to 22. Level 0
 * is libzstd's default, level 3; negative levels share one cheaper figure.
 */
private val STREAM_ENCODER_COSTS =
    longArrayOf(
        533_825,
        730_433,
        1_254_721,
        2_565_441,
        3_614_017,
        3_614_017,
        6_759_745,
        6_759_745,
        13_051_201,
        25_634_113,
        25_634_113,
        50_799_937,
        34_022_721,
        50_799_937,
        67_577_153,
        34_171_969,
        50_949_185,
        51_271_424,
        84_825_856,
        168_711_936,
        336_484_096,
        672_028_416,
    )
private const val STREAM_NEGATIVE_LEVEL_ENCODER_COST = 501_057L

private fun streamEncoderCost(level: Int): Long =
    when {
        level < 0 -> STREAM_NEGATIVE_LEVEL_ENCODER_COST
        level == 0 -> STREAM_ENCODER_COSTS[2]
        else -> STREAM_ENCODER_COSTS[minOf(level, STREAM_ENCODER_COSTS.size) - 1]
    }

/** Request messages go through the context from this message of the direction on. */
private const val STREAM_COMPRESSION_START = 3

/**
 * A request message as it goes on the wire: the [payload] of a frame of [type], one of
 * ZSTD_STREAM_MESSAGE, FIELD_MESSAGE and ZSTD_FIELD_MESSAGE.
 */
internal class EncodedRequest(
    val type: Long,
    val payload: ByteArray,
)

/**
 * The stream compression and field compression of one call. Created only when the call offers
 * either: [offer] is the call's `stream_compression`, which a channel without zstd ([compression]
 * null) leaves out, and [fieldOffer] its `field_compression`.
 *
 * Responses are decompressed with one zstd context if the response direction is enabled, and decoded
 * field by field with one [FieldDecoder] if field compression is offered for it. Requests are
 * compressed with another context from their third message once the server's ANSWER accepted them,
 * or from the start of an [optimistic] call, which the server accepts or refuses before reading any
 * of them; they are field-compressed once the ANSWER accepted that, never optimistically, and a
 * field-compressed message also goes through the zstd context while it runs and pays. The sender and
 * the receiver each use their half; [close] may come from either.
 */
internal class CallStreams private constructor(
    private val compression: Compression?,
    private val budget: StreamCompressionBudget,
    private val directions: CompressStream,
    private val dictionaries: CallCompression?,
    private val decoderReservation: StreamCompressionBudget.Reservation?,
    val optimistic: Boolean,
    private val fieldSender: FieldSender?,
    private val fieldDecoder: FieldDecoder?,
    private val fieldDecoderReservation: StreamCompressionBudget.Reservation?,
) {
    val offer =
        when {
            compression == null -> StreamCompression.NONE
            optimistic -> StreamCompression.OPTIMISTIC
            else -> StreamCompression.ENABLED
        }

    /** Whether the call offers field compression: it decodes the field-compressed responses it may get, and encodes requests once answered. */
    val fieldOffer = fieldSender != null || fieldDecoder != null

    private val lock = Any()
    private var closed = false

    /**
     * Whether requests may be compressed: once the server answered, or from the start of an
     * optimistic call, which a server accepts or refuses before reading any of them.
     */
    @Volatile
    private var requestsEnabled = optimistic
    private var sent = 0
    private var stopped = false
    private var encoder: ZstdStreamEncoder? = null
    private var encoderReservation: StreamCompressionBudget.Reservation? = null

    private var decoder: ZstdStreamDecoder? = null
    private var inFrame = false
    private var failed = false

    /**
     * Records the server's answer from the call's ANSWER: [accepted] enables compressed requests, and
     * [fieldsAccepted] field-compressed ones. An optimistic call already compresses, and the server
     * accepts it with its ANSWER.
     */
    fun learn(
        accepted: Boolean,
        fieldsAccepted: Boolean = false,
    ) {
        if (fieldsAccepted) fieldSender?.enabled = true
        if (!accepted || compression == null || !directions.requests) return
        requestsEnabled = true
        // The server decodes again: later calls to it may be optimistic.
        budget.optimistic = true
    }

    /**
     * The frame of a request message when it is compressed: a FIELD_MESSAGE once the server's answer
     * accepted field-compressed requests (a ZSTD_FIELD_MESSAGE while the zstd context runs and pays),
     * a ZSTD_STREAM_MESSAGE once the zstd context runs, or null if it travels in another frame: before
     * the third message, before the answer, when the budget is spent or when the field encoder
     * declines the message.
     */
    fun encodeRequest(message: ByteArray): EncodedRequest? =
        synchronized(lock) {
            sent++
            if (closed) return null
            val sender = fieldSender
            if (sender != null && sender.active) encodeFields(sender, message)?.let { return it }
            startEncoderIfDue()
            val encoder = encoder ?: return null
            QuicVarint.encode(message.size.toLong()).let { EncodedRequest(FrameType.ZSTD_STREAM_MESSAGE, it + compress(encoder, message)) }
        }

    /**
     * Encodes a message with field compression, as a ZSTD_FIELD_MESSAGE while the zstd context runs
     * and pays, else as a FIELD_MESSAGE. It returns null, and changes nothing, when the field encoder
     * declines the message; the caller then sends it another way.
     */
    private fun encodeFields(
        sender: FieldSender,
        message: ByteArray,
    ): EncodedRequest? {
        val fields = sender.encoder.encode(message) ?: return null
        if (sender.maxFrame > 0 && fields.size > sender.maxFrame) {
            // The receiver would refuse the frame, and has not seen the message, so the direction
            // sends no more field-compressed messages.
            sender.stop()
            return null
        }
        sender.cover()
        if (sender.gate.compress()) {
            startEncoderIfDue()
            encoder?.let { encoder ->
                val payload = QuicVarint.encode(fields.size.toLong()) + compress(encoder, fields)
                sender.gate.record(fields.size, payload.size)
                return EncodedRequest(FrameType.ZSTD_FIELD_MESSAGE, payload)
            }
        }
        return EncodedRequest(FrameType.FIELD_MESSAGE, fields)
    }

    private fun compress(
        encoder: ZstdStreamEncoder,
        data: ByteArray,
    ): ByteArray =
        try {
            encoder.compress(data)
        } catch (error: RuntimeException) {
            // The context is unusable, and the server's is now ahead of it.
            throw TrevRpcException(Status.internal("stream compression failed"), error)
        }

    /** Starts the request context if the message being sent is the first it compresses with one. */
    private fun startEncoderIfDue() {
        if (compression != null && encoder == null && !stopped && sent >= STREAM_COMPRESSION_START && requestsEnabled) start(compression)
    }

    /** Creates the request context, starting from the request dictionary the server confirmed. */
    private fun start(compression: Compression) {
        val reservation = budget.reserve(streamEncoderCost(compression.level))
        if (reservation == null) {
            stopped = true
            return
        }
        try {
            encoder = ZstdStreamEncoder(compression.level, dictionaries?.confirmedRequest?.codec)
            encoderReservation = reservation
        } catch (_: RuntimeException) {
            reservation.release()
            stopped = true
        }
    }

    /**
     * Decompresses a response read from a ZSTD_STREAM_MESSAGE frame, or decodes one read from a
     * FIELD_MESSAGE or ZSTD_FIELD_MESSAGE. A message above [maxSize] is `ResourceExhausted`, found
     * before decompressing a ZSTD_STREAM_MESSAGE or ZSTD_FIELD_MESSAGE, and as decoding passes it for
     * a field message; every other fault is `Internal`, after which the direction cannot continue.
     */
    fun inflate(
        message: ResponseFrame.Message,
        maxSize: Int,
    ): ResponseFrame.Message {
        val size = message.streamSize
        if (size != null && size > maxSize) {
            throw TrevRpcException(Status.resourceExhausted("response message is $size bytes, maximum is $maxSize"))
        }
        synchronized(lock) {
            if (closed || failed) throw invalidStream("stream-compressed message where stream compression is not enabled")
            try {
                val body =
                    if (message.fields) {
                        decodeFields(message, size, maxSize)
                    } else {
                        if (!directions.responses || decoderReservation == null) {
                            throw invalidStream("stream-compressed message where stream compression is not enabled")
                        }
                        decode(message.body, checkNotNull(size))
                    }
                return ResponseFrame.Message(body, null, null, message.timing)
            } catch (error: TrevRpcException) {
                failed = true
                throw error
            }
        }
    }

    /**
     * Decodes the payload of a FIELD_MESSAGE ([size] null), or of a ZSTD_FIELD_MESSAGE, whose chunk
     * the call's zstd context decompresses to [size] bytes first.
     */
    private fun decodeFields(
        message: ResponseFrame.Message,
        size: Int?,
        maxSize: Int,
    ): ByteArray {
        if (size != null && (!directions.responses || decoderReservation == null)) {
            throw invalidStream("stream-compressed message where stream compression is not enabled")
        }
        val decoder = fieldDecoder ?: throw invalidStream("field-compressed message where field compression is not enabled")
        val payload = if (size == null) message.body else decode(message.body, size)
        try {
            return decoder.decode(payload, maxSize)
        } catch (_: FieldTooLargeException) {
            throw TrevRpcException(Status.resourceExhausted("field-compressed message exceeds maximum $maxSize"))
        } catch (error: FieldFormatException) {
            throw invalidStream("invalid FIELD_MESSAGE payload: ${error.message}")
        }
    }

    private fun decode(
        chunk: ByteArray,
        size: Int,
    ): ByteArray {
        val info = parseZstdStreamChunk(chunk, atFrameStart = !inFrame) ?: throw invalidStream("invalid ZSTD_STREAM_MESSAGE payload")
        val decoder = decoder ?: ZstdStreamDecoder().also { decoder = it }
        if (info.startsFrame) {
            val dictionary =
                if (info.dictionaryId == 0u) {
                    null
                } else {
                    dictionaries?.acceptedResponse?.takeIf { it.info.id == info.dictionaryId }
                        ?: throw invalidStream("stream-compressed message uses dictionary ${info.dictionaryId}, which is not accepted")
                }
            decoder.startFrame(dictionary?.codec)
        }
        val body = decoder.decompress(chunk, size) ?: throw invalidStream("invalid ZSTD_STREAM_MESSAGE payload")
        if (chunk.isNotEmpty()) inFrame = !info.endsFrame
        return body
    }

    /** Ends the call's stream compression: its contexts are freed and its memory returned. */
    fun close() {
        synchronized(lock) {
            if (closed) return
            closed = true
            encoder?.close()
            encoder = null
            decoder?.close()
            decoder = null
        }
        encoderReservation?.release()
        decoderReservation?.release()
        fieldSender?.release()
        fieldDecoderReservation?.release()
    }

    companion object {
        /**
         * The stream compression and field compression of a call to a method whose [directions] may
         * use them, or null if the call offers neither: no direction applies, the budget is off, a call
         * whose responses stream cannot reserve their zstd context, or no zstd ([compression] null) and
         * no field compression. It is optimistic when its requests may be compressed, [optimistic]
         * allows it, and the server has not refused an optimistic call since it last answered one.
         *
         * Field compression is offered unless the budget turned it off or the call's responses stream
         * and are not field-compressed, which the client then could not decode; [streamsResponses] says
         * whether they stream. The field state of the responses is reserved now, since the server may
         * start sending as soon as it reads the offer, and the first step of the requests'. Without
         * room for the responses' state the call offers no field compression, in either direction.
         * [maxFrameSize] is the largest payload the server takes.
         */
        fun open(
            compression: Compression?,
            budget: StreamCompressionBudget?,
            directions: CompressStream,
            dictionaries: CallCompression?,
            optimistic: Boolean = true,
            streamsResponses: Boolean = directions.responses,
            maxFrameSize: Int = DEFAULT_MAX_FRAME_SIZE,
        ): CallStreams? {
            if (budget == null || !budget.enabled || !directions.any) return null
            val reservation =
                if (compression != null && directions.responses) budget.reserve(STREAM_DECODER_COST) ?: return null else null
            var fields = budget.fieldCompression && (directions.responses || !streamsResponses)
            var fieldDecoder: FieldDecoder? = null
            var fieldDecoderReservation: StreamCompressionBudget.Reservation? = null
            if (fields && directions.responses) {
                fieldDecoderReservation = budget.reserve(FIELD_DECODER_MEMORY)
                if (fieldDecoderReservation == null) fields = false else fieldDecoder = FieldDecoder()
            }
            var fieldSender: FieldSender? = null
            if (fields && directions.requests) {
                val senderReservation = budget.reserve(FIELD_RESERVATION_STEP)
                if (senderReservation != null) {
                    fieldSender = FieldSender(senderReservation, maxFrameSize)
                } else if (fieldDecoder == null) {
                    fields = false
                }
            }
            if (compression == null && !fields) return null
            val optimisticCall = compression != null && optimistic && directions.requests && budget.optimistic
            return CallStreams(
                compression,
                budget,
                directions,
                dictionaries,
                reservation,
                optimisticCall,
                fieldSender,
                fieldDecoder,
                fieldDecoderReservation,
            )
        }
    }
}

private fun invalidStream(message: String) = TrevRpcException(Status.internal(message))
