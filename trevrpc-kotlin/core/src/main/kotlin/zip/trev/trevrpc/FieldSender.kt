package zip.trev.trevrpc

/** The steps in which a field sender reserves memory for what its state holds. */
internal const val FIELD_RESERVATION_STEP = 32L * 1024

/** How many messages a direction sends without zstd before it tries zstd on its field messages again. */
internal const val FIELD_PROBE_EVERY = 32

/**
 * Whether zstd is worth running on a direction's field-compressed messages: a decaying average of the
 * bytes it saved on the recent messages it compressed, and a probe every so often while it is off.
 * The choice travels as the frame type, so it costs no bytes, and messages sent without zstd never
 * enter its context.
 */
internal class FieldGate {
    /** The bytes saved per message, in sixteenths, decaying by an eighth per compressed message. */
    var savings = 16L
        private set
    private var skipped = 0

    /** Whether the next message should be compressed with zstd. */
    fun compress(): Boolean {
        if (savings > 0 || skipped >= FIELD_PROBE_EVERY) {
            skipped = 0
            return true
        }
        skipped++
        return false
    }

    /** Counts a message of [plain] bytes that zstd made [compressed] bytes. */
    fun record(
        plain: Int,
        compressed: Int,
    ) {
        savings = savings - savings / 8 + (plain - compressed) * 2L
    }
}

/**
 * The field compression of a call's request direction, from its sender's side. It holds memory in
 * proportion to what its state holds, reserved in steps as it grows, and gives it all back when the
 * direction stops, which it does when the budget cannot grow or a payload is too large to send.
 * [maxFrame] is the largest payload the receiver takes. One thread at a time may use it, but
 * [release] may come from another.
 */
internal class FieldSender(
    private val reservation: StreamCompressionBudget.Reservation,
    val maxFrame: Int,
) {
    var encoder = FieldEncoder()
        private set
    val gate = FieldGate()

    /** Whether the server's ANSWER accepted field-compressed requests. */
    @Volatile
    var enabled = false

    /**
     * Set once the direction sends no more field-compressed messages: a payload came out too large to
     * send, so the encoder's state has a message the receiver never sees, or the budget could not
     * grow to cover what the state holds.
     */
    @Volatile
    var stopped = false
        private set

    /** Whether messages may be field-compressed now. */
    val active: Boolean
        get() = enabled && !stopped && !encoder.broken

    /** Stops field compression for the rest of the direction, freeing the encoder's state and its reservation. */
    fun stop() {
        stopped = true
        encoder = FieldEncoder()
        reservation.release()
    }

    /**
     * Grows the reservation to cover what the encoder's state holds, or stops the direction when the
     * budget cannot: the message just encoded still goes out, and the ones after it in other frames.
     */
    fun cover() {
        while (reservation.size < encoder.held) {
            if (!reservation.grow(FIELD_RESERVATION_STEP)) {
                stop()
                return
            }
        }
    }

    /** Gives back the memory. */
    fun release() {
        reservation.release()
    }
}
