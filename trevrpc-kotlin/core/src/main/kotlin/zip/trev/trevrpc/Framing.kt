package zip.trev.trevrpc

/** Frame type numbers. Every other type is unknown and skipped by receivers. */
object FrameType {
    const val MESSAGE: Long = 0
    const val REQUEST: Long = 1
    const val HEADERS: Long = 2
    const val STATUS: Long = 3
    const val ZSTD_MESSAGE: Long = 4
    const val ZSTD_STREAM_MESSAGE: Long = 5
    const val ANSWER: Long = 6
    const val DATAGRAM_COUNT: Long = 7
    const val STREAM_COUNT: Long = 8

    /** A request-stream frame that changes a running call's priority; this client never sends it. */
    const val PRIORITY_UPDATE: Long = 9

    /** A message encoded field by field against the direction's earlier messages (field compression). */
    const val FIELD_MESSAGE: Long = 10

    /** A FIELD_MESSAGE payload compressed with the direction's zstd context. */
    const val ZSTD_FIELD_MESSAGE: Long = 11

    fun isKnown(type: Long): Boolean = type in MESSAGE..ZSTD_FIELD_MESSAGE

    /** Whether frames of [type] carry one application message, possibly compressed. */
    internal fun carriesMessage(type: Long): Boolean =
        type == MESSAGE ||
            type == ZSTD_MESSAGE ||
            type == ZSTD_STREAM_MESSAGE ||
            type == FIELD_MESSAGE ||
            type == ZSTD_FIELD_MESSAGE
}

/**
 * A known frame read from the wire. [type] is one of [FrameType]. [timing] is how a message frame
 * arrived, when the [FrameDecoder] that read it was timed.
 */
class Frame(
    val type: Long,
    val payload: ByteArray,
    val timing: MessageTiming? = null,
)

/**
 * Encodes one frame: type and length as QUIC varints, then the payload. The payload is limited by
 * [maxFrameSize] before anything is allocated.
 */
fun encodeFrame(
    type: Long,
    payload: ByteArray,
    maxFrameSize: Int = DEFAULT_MAX_FRAME_SIZE,
): ByteArray {
    checkFrameSize(payload.size, maxFrameSize)
    return ByteArray(frameSize(type, payload.size)).also { writeFrame(it, 0, type, payload) }
}

/**
 * Encodes a MESSAGE, ZSTD_MESSAGE, ZSTD_STREAM_MESSAGE, FIELD_MESSAGE or ZSTD_FIELD_MESSAGE frame. A
 * compressed message counts at the size of the message it carries (of the FIELD_MESSAGE payload a
 * ZSTD_FIELD_MESSAGE carries), so that size is limited by [maxFrameSize] too.
 */
fun encodeMessageFrame(
    type: Long,
    payload: ByteArray,
    maxFrameSize: Int = DEFAULT_MAX_FRAME_SIZE,
): ByteArray {
    when (type) {
        FrameType.ZSTD_MESSAGE -> {
            val header = requireNotNull(parseZstdHeader(payload)) { "invalid ZSTD_MESSAGE payload" }
            checkFrameSize(header.contentSize, maxFrameSize)
        }

        FrameType.ZSTD_STREAM_MESSAGE, FrameType.ZSTD_FIELD_MESSAGE -> {
            checkFrameSize(QuicVarint.decode(payload), maxFrameSize)
        }

        else -> {
            require(type == FrameType.MESSAGE || type == FrameType.FIELD_MESSAGE) { "frame type $type does not carry a message" }
        }
    }
    return encodeFrame(type, payload, maxFrameSize)
}

/** Encodes a REQUEST frame, followed by the first MESSAGE frame when [firstMessage] is present. */
fun encodeRequestFrames(
    request: RpcRequest,
    firstMessage: ByteArray?,
    maxFrameSize: Int = DEFAULT_MAX_FRAME_SIZE,
): ByteArray {
    val requestPayload = WireCodec.encode(request)
    checkFrameSize(requestPayload.size, maxFrameSize)
    if (firstMessage == null) return encodeFrame(FrameType.REQUEST, requestPayload, maxFrameSize)
    checkFrameSize(firstMessage.size, maxFrameSize)
    val requestSize = frameSize(FrameType.REQUEST, requestPayload.size)
    return ByteArray(requestSize + frameSize(FrameType.MESSAGE, firstMessage.size)).also { encoded ->
        val offset = writeFrame(encoded, 0, FrameType.REQUEST, requestPayload)
        writeFrame(encoded, offset, FrameType.MESSAGE, firstMessage)
    }
}

private fun frameSize(
    type: Long,
    payloadSize: Int,
): Int = QuicVarint.size(type) + QuicVarint.size(payloadSize.toLong()) + payloadSize

private fun writeFrame(
    output: ByteArray,
    initialOffset: Int,
    type: Long,
    payload: ByteArray,
): Int {
    var offset = QuicVarint.write(output, initialOffset, type)
    offset = QuicVarint.write(output, offset, payload.size.toLong())
    payload.copyInto(output, offset)
    return offset + payload.size
}

/**
 * Incremental frame reader. Chunk boundaries are arbitrary: the frame header is parsed across
 * chunks, the declared length is checked against [maxFrameSize] before any payload is allocated,
 * and frames of unknown type are discarded without being buffered.
 *
 * A [timed] decoder also records how each message frame arrived, from the time of every chunk it
 * is fed (see [feed]); an untimed one reads no times and allocates nothing for them.
 */
class FrameDecoder(
    val maxFrameSize: Int = DEFAULT_MAX_FRAME_SIZE,
    private val timed: Boolean = false,
) {
    private enum class Phase { TYPE, LENGTH, PAYLOAD, SKIP }

    private val varint = ByteArray(8)
    private var varintBytes = 0
    private var varintLength = 0
    private var phase = Phase.TYPE
    private var type = 0L
    private var payload = EMPTY
    private var payloadBytes = 0
    private var skipRemaining = 0L
    private var failure: TrevRpcException? = null

    /**
     * Where the chunk being fed lies in the stream, used only when timed: the offsets count the bytes
     * fed so far, [chunkAt] is when the chunk's read completed, and a chunk is one read, so it has
     * one time.
     */
    private var chunkStart = 0L
    private var chunkAt = 0L
    private var chunkEnd = 0L

    /** The frame being read: its first byte's stream offset, when the read that brought it completed, and where that read ended. */
    private var frameStart = 0L
    private var firstAt = 0L
    private var firstEnd = 0L

    init {
        require(maxFrameSize >= 0) { "maxFrameSize must be non-negative" }
    }

    /**
     * Feeds one read of the transport, which completed at [at] (any monotonic clock, in
     * nanoseconds; only a timed decoder reads it), and returns the frames it completed.
     */
    fun feed(
        chunk: ByteArray,
        at: Long = 0L,
    ): List<Frame> {
        failure?.let { throw it }
        val frames = mutableListOf<Frame>()
        var offset = 0
        if (timed) {
            chunkStart = chunkEnd
            chunkEnd += chunk.size
            chunkAt = at
        }
        try {
            while (offset < chunk.size) {
                when (phase) {
                    Phase.TYPE -> {
                        // The first byte of a frame comes from the chunk that holds it, whether the
                        // frame starts in the middle of it or at its first byte.
                        if (timed && varintBytes == 0) {
                            frameStart = chunkStart + offset
                            firstAt = chunkAt
                            firstEnd = chunkEnd
                        }
                        offset = readVarint(chunk, offset)
                        if (varintLength != 0 && varintBytes == varintLength) {
                            type = takeVarint()
                            phase = Phase.LENGTH
                        }
                    }

                    Phase.LENGTH -> {
                        offset = readVarint(chunk, offset)
                        if (varintLength != 0 && varintBytes == varintLength) {
                            startPayload(takeVarint(), frames, offset)
                        }
                    }

                    Phase.PAYLOAD -> {
                        val copied = minOf(payload.size - payloadBytes, chunk.size - offset)
                        chunk.copyInto(payload, payloadBytes, offset, offset + copied)
                        payloadBytes += copied
                        offset += copied
                        if (payloadBytes == payload.size) {
                            frames += Frame(type, payload, arrival(offset))
                            resetFrame()
                        }
                    }

                    Phase.SKIP -> {
                        val skipped = minOf(skipRemaining, (chunk.size - offset).toLong()).toInt()
                        offset += skipped
                        skipRemaining -= skipped
                        if (skipRemaining == 0L) resetFrame()
                    }
                }
            }
        } catch (error: TrevRpcException) {
            failure = error
            throw error
        }
        return frames
    }

    /** Call at transport end of stream; throws when the stream ended inside a frame. */
    fun finish() {
        failure?.let { throw it }
        if (phase != Phase.TYPE || varintBytes != 0) {
            throw TrevRpcException(Status.internal("framed stream ended with a partial frame"))
        }
    }

    /**
     * How the frame that ended at [offset] of the chunk being fed arrived, or null when this decoder
     * is not timed or the frame carries no message.
     */
    private fun arrival(offset: Int): MessageTiming? {
        if (!timed || !FrameType.carriesMessage(type)) return null
        val end = chunkStart + offset
        return MessageTiming(
            firstByteAt = firstAt,
            lastByteAt = chunkAt,
            wireSize = (end - frameStart).toInt(),
            laterBytes = maxOf(0L, end - firstEnd).toInt(),
        )
    }

    private fun startPayload(
        declared: Long,
        frames: MutableList<Frame>,
        offset: Int,
    ) {
        if (declared > maxFrameSize.toLong()) {
            throw TrevRpcException(
                Status.resourceExhausted("declared frame payload is $declared bytes, maximum is $maxFrameSize"),
            )
        }
        val known = FrameType.isKnown(type)
        if (declared == 0L) {
            if (known) frames += Frame(type, EMPTY, arrival(offset))
            resetFrame()
        } else if (known) {
            payload = ByteArray(declared.toInt())
            payloadBytes = 0
            phase = Phase.PAYLOAD
        } else {
            skipRemaining = declared
            phase = Phase.SKIP
        }
    }

    /** Copies header bytes into [varint]; returns the new chunk offset. */
    private fun readVarint(
        chunk: ByteArray,
        initialOffset: Int,
    ): Int {
        var offset = initialOffset
        if (varintLength == 0) {
            varintLength = QuicVarint.encodedLength(chunk[offset])
        }
        val copied = minOf(varintLength - varintBytes, chunk.size - offset)
        chunk.copyInto(varint, varintBytes, offset, offset + copied)
        varintBytes += copied
        offset += copied
        return offset
    }

    private fun takeVarint(): Long {
        val value = QuicVarint.decode(varint)
        varintBytes = 0
        varintLength = 0
        return value
    }

    private fun resetFrame() {
        phase = Phase.TYPE
        payload = EMPTY
        payloadBytes = 0
        skipRemaining = 0
    }

    private companion object {
        val EMPTY = ByteArray(0)
    }
}

private fun checkFrameSize(
    size: Long,
    maxFrameSize: Int,
) {
    require(maxFrameSize >= 0) { "maxFrameSize must be non-negative" }
    if (size > maxFrameSize) {
        throw TrevRpcException(
            Status.resourceExhausted("frame payload is $size bytes, maximum is $maxFrameSize"),
        )
    }
}

private fun checkFrameSize(
    size: Int,
    maxFrameSize: Int,
) = checkFrameSize(size.toLong(), maxFrameSize)
