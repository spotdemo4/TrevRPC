package zip.trev.trevrpc

/**
 * When a received response message arrived, and how many bytes it took on the wire. A call opts in
 * with [CallOptions.messageTiming], and [ServerStreamingCall.receiveTimed] and
 * [BidirectionalStreamingCall.receiveTimed] return it with each message; a call that did not opt
 * in gets null.
 *
 * The times are [System.nanoTime] values, in nanoseconds, taken when Cronet completed the read that
 * brought the bytes. Only their differences, and differences to other [System.nanoTime] values of
 * this process, mean anything. Over HTTP/3 a read completes as its bytes arrive; over HTTP/2
 * Cronet holds a read for about a millisecond while data keeps arriving, so the times are that
 * much coarser.
 *
 * Unlike the other TrevRPC runtimes, this client reads its response ahead of the caller on every
 * call: Cronet's reads run ahead of decoding, up to four undecoded reads and (by default) eight
 * decoded frames. The times therefore say when the bytes arrived,
 * not when the caller asked for the message, until a caller that falls far behind fills those
 * bounds: from then on reading pauses, and the bytes of later messages arrive (and are timed) only
 * as the caller makes room, which delays both times and squeezes them together, so a rate
 * estimated from them comes out too high.
 *
 * To estimate how fast the network delivers, divide [laterBytes] by the time from [firstByteAt] to
 * [lastByteAt]: the bytes of the first read may have waited in a buffer, so they say nothing about
 * how long they took to arrive. A message that arrived in one read has no later bytes, and gives no
 * estimate.
 *
 * Calls of this client have no datagrams and no message streams (Cronet offers neither), so every
 * message arrives on the call's stream. Generated clients return flows of plain messages and give
 * no timing; use the call objects of [Client.openServerStreaming] and
 * [Client.openBidirectionalStreaming].
 */
data class MessageTiming(
    /** When the read that brought the first byte of the message's frame completed, in [System.nanoTime] nanoseconds. */
    val firstByteAt: Long,
    /** When the read that brought the last byte of the message's frame completed, in [System.nanoTime] nanoseconds. */
    val lastByteAt: Long,
    /** The size of the message's frame as it arrived, header included, and compressed if the message was. */
    val wireSize: Int,
    /** How many of the [wireSize] bytes arrived after the read that brought the first byte. */
    val laterBytes: Int,
)

/** A response message with [timing], which is null when the call did not opt in with [CallOptions.messageTiming]. */
data class TimedMessage<T>(
    val message: T,
    val timing: MessageTiming?,
)
