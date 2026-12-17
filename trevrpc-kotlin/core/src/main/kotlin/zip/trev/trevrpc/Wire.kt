package zip.trev.trevrpc

enum class RpcKind(
    val value: Int,
) {
    UNARY(0),
    CLIENT_STREAMING(1),
    SERVER_STREAMING(2),
    BIDIRECTIONAL_STREAMING(3),
    ;

    /** Whether calls of this kind stream their requests. */
    internal val streamsRequests: Boolean
        get() = this == CLIENT_STREAMING || this == BIDIRECTIONAL_STREAMING

    /** Whether calls of this kind stream their responses. */
    internal val streamsResponses: Boolean
        get() = this == SERVER_STREAMING || this == BIDIRECTIONAL_STREAMING

    companion object {
        fun fromValue(value: Int): RpcKind? = entries.firstOrNull { it.value == value }
    }
}

/**
 * REQUEST frame payload. The request message travels separately in MESSAGE frames. [method] is the
 * method path `/package.Service/Method`. Frames carry no wire version: the transport fixes it.
 */
data class RpcRequest(
    val method: String,
    val metadata: Metadata = Metadata.EMPTY,
    val kindValue: Int = RpcKind.UNARY.value,
    val timeoutNanos: ULong = 0uL,
    /**
     * The datagram flow ID the client allocated for the call, or zero for none. Cronet exposes no
     * datagram API, so this client never sets it and its calls stay reliable on the stream. The
     * field exists so the codec round-trips what other runtimes send.
     */
    val datagramFlow: ULong = 0uL,
    /** The dictionaries the client accepts on this call's response messages. */
    val acceptDictionaries: List<UInt> = emptyList(),
    /** The dictionaries the client asks the server about, with their fingerprints. */
    val dictionaryQuery: List<DictionaryInfo> = emptyList(),
    /**
     * The client's part in stream compression: with [StreamCompression.ENABLED] it decodes
     * stream-compressed responses, and with [StreamCompression.OPTIMISTIC] it also compresses
     * requests without waiting for the answer.
     */
    val streamCompression: StreamCompression = StreamCompression.NONE,
    /**
     * The channel's connection metadata, which the server merges into [metadata] before it
     * validates and authorizes the call, the call's own entries winning. This client offers the set
     * whole on every call: Cronet hides which calls share a connection, and a server confirms a set
     * only on connections that keep one, which the ordinary HTTP mapping does not.
     */
    val connectionMetadata: ConnectionMetadata? = null,
    /** How the client ranks the call against its other calls, or null for the default. */
    val priority: Priority? = null,
    /**
     * The client takes part in message streams on the call's flow. Cronet exposes no datagrams and
     * no unidirectional streams, so this client never sets it and keeps every message on the call's
     * stream. The field exists so the codec round-trips what other runtimes send.
     */
    val messageStreams: Boolean = false,
    /**
     * The client takes part in field compression: it decodes FIELD_MESSAGE frames on the response
     * stream (and ZSTD_FIELD_MESSAGE ones when it also offers stream compression), and would send
     * them once the server's answer says it decodes them. [Client] sets it on calls to methods that
     * allow stream compression, whether or not the channel configures zstd.
     */
    val fieldCompression: Boolean = false,
    /**
     * Not on the wire: asks the transport to record how each response message arrives, as
     * [ResponseFrame.Message.timing], which [CallOptions.messageTiming] sets on server-streaming
     * and bidirectional calls. A transport that cannot time its reads leaves the timing null.
     */
    val timeMessages: Boolean = false,
) {
    val kind: RpcKind?
        get() = RpcKind.fromValue(kindValue)
}

/**
 * How a call ranks against the other calls on its connection, with the meaning of RFC 9218's
 * urgency and incremental parameters: [urgency] runs from 0, most urgent, to 7, least urgent
 * (larger values count as 7, as in every TrevRPC runtime), and an [incremental] call shares bandwidth with the other incremental calls of its urgency, while one
 * that is not goes ahead of them, one call at a time. A call without a priority ranks as urgency 3,
 * incremental. Priority is advisory: senders order the data they have queued by it.
 */
data class Priority(
    val urgency: Int = 3,
    val incremental: Boolean = false,
) {
    init {
        require(urgency >= 0) { "urgency $urgency is negative" }
    }

    /** This priority as it is sent: an urgency above [MAX_URGENCY] counts as [MAX_URGENCY]. */
    fun clamped(): Priority = if (urgency <= MAX_URGENCY) this else copy(urgency = MAX_URGENCY)

    companion object {
        /** The least urgent urgency. */
        const val MAX_URGENCY = 7
    }
}

/** HEADERS frame payload: the response header metadata. */
data class RpcHeaders(
    val metadata: Metadata = Metadata.EMPTY,
)

/**
 * ANSWER frame payload: the server's answer to the REQUEST's negotiation fields, which it sends
 * before any HEADERS. A field it leaves out means no, or none.
 */
data class RpcAnswer(
    /** The answer to the request's `dictionaryQuery`: the queried dictionaries the server holds. */
    val dictionaries: List<DictionaryInfo> = emptyList(),
    /** The server decodes the call's stream-compressed requests. */
    val streamCompression: Boolean = false,
    /** The ID of the offered connection metadata the server stored for the connection, or zero. */
    val connectionMetadataId: UInt = 0u,
    /** The server accepts request message streams on the call. This client never sends any. */
    val messageStreams: Boolean = false,
    /** The server decodes the call's field-compressed requests. */
    val fieldCompression: Boolean = false,
)

/**
 * Request metadata a channel sets once for all its calls, such as a bearer token. [id] names this
 * version of the set, which changes with the set. A REQUEST carries it as an offer, with [metadata]
 * non-empty, or as a reference to the set the server confirmed, with [metadata] empty; this client
 * only offers.
 */
data class ConnectionMetadata(
    val id: UInt,
    val metadata: Metadata = Metadata.EMPTY,
)

/**
 * A client's part in stream compression, whose zstd windows are at most 64 KiB. [ENABLED] says the
 * client decodes stream-compressed responses and would compress requests once the server answers;
 * [OPTIMISTIC] says it compresses requests from the start of the call, without waiting for the
 * answer, and the server accepts the call or refuses it before any application code runs.
 */
enum class StreamCompression(
    val value: Int,
) {
    NONE(0),
    ENABLED(1),
    OPTIMISTIC(2),
    ;

    companion object {
        fun fromValue(value: Int): StreamCompression? = entries.firstOrNull { it.value == value }
    }
}

/** A compression dictionary in negotiation fields: its Dictionary_ID and fingerprint. */
class DictionaryInfo(
    val id: UInt,
    fingerprint: ByteArray,
) {
    private val fingerprintBytes = fingerprint.copyOf()

    /** The first 8 bytes of the SHA-256 digest of the dictionary. */
    val fingerprint: ByteArray
        get() = fingerprintBytes.copyOf()

    override fun equals(other: Any?): Boolean =
        other is DictionaryInfo && id == other.id && fingerprintBytes.contentEquals(other.fingerprintBytes)

    override fun hashCode(): Int = 31 * id.hashCode() + fingerprintBytes.contentHashCode()

    override fun toString(): String = "DictionaryInfo(id=$id, fingerprint=${fingerprintBytes.joinToString("") { "%02x".format(it) }})"
}

/**
 * STATUS frame payload. [refusedStreamCompression] is set on the lone STATUS of an optimistic call
 * the server refused before any application code ran, which the client replays.
 */
data class RpcStatus(
    val statusValue: UInt = Code.OK.value,
    val message: String = "",
    val metadata: Metadata = Metadata.EMPTY,
    val refusedStreamCompression: Boolean = false,
    val details: List<StatusDetail> = emptyList(),
) {
    val status: Status
        get() = Status(Code.fromValue(statusValue), message, metadata, details)

    companion object {
        fun fromStatus(status: Status): RpcStatus = RpcStatus(status.code.value, status.message, status.metadata, details = status.details)
    }
}

/** A decoded response-stream frame. Unknown frames never reach this type. */
sealed interface ResponseFrame {
    /**
     * The server's answer to the call's negotiation: [dictionaries] answers its dictionary query,
     * [streamCompression] says the server decodes its stream-compressed requests, and
     * [fieldCompression] its field-compressed ones. It is not header metadata; [Client] consumes it
     * before the headers.
     */
    class Answer(
        val dictionaries: List<DictionaryInfo> = emptyList(),
        val streamCompression: Boolean = false,
        val fieldCompression: Boolean = false,
    ) : ResponseFrame

    /** Response headers. Absent headers are equivalent to empty ones. */
    class Headers(
        val metadata: Metadata = Metadata.EMPTY,
    ) : ResponseFrame

    /**
     * One application message. A message read from a ZSTD_MESSAGE, ZSTD_STREAM_MESSAGE,
     * FIELD_MESSAGE or ZSTD_FIELD_MESSAGE frame is still compressed: [body] is the zstd data or the
     * field payload, and [compressed] is set until [Client] decompresses it. [streamSize] is the
     * declared size of a ZSTD_STREAM_MESSAGE, or of the field payload a ZSTD_FIELD_MESSAGE
     * compresses; [fields] says the message is field-compressed. [timing] is how the message's
     * frame arrived, which a transport sets when [RpcRequest.timeMessages] asked for it.
     */
    class Message internal constructor(
        val body: ByteArray,
        internal val zstd: ZstdHeader?,
        internal val streamSize: Int? = null,
        val timing: MessageTiming? = null,
        internal val fields: Boolean = false,
    ) : ResponseFrame {
        /** One raw protobuf-encoded message. */
        constructor(body: ByteArray) : this(body, null)

        val compressed: Boolean
            get() = zstd != null || streamSize != null || fields
    }

    /**
     * How many datagrams the server sent on the call's datagram flow, right before STATUS. Calls of
     * this client never have a flow, so [CallStream] only checks where it is and drops it.
     */
    class DatagramCount(
        val count: Long,
    ) : ResponseFrame

    /**
     * How many message streams the server ended with FIN in the response direction, right before
     * STATUS and after any DATAGRAM_COUNT. Calls of this client never negotiate message streams, so
     * [CallStream] only checks where it is and drops it.
     */
    class StreamCount(
        val count: Long,
    ) : ResponseFrame

    /**
     * The terminal status, carrying trailing metadata. [refusedStreamCompression] marks a server's
     * refusal of an optimistic call, which [Client] replays instead of reporting.
     */
    class Status(
        val status: zip.trev.trevrpc.Status,
        val refusedStreamCompression: Boolean = false,
    ) : ResponseFrame
}
