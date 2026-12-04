package zip.trev.trevrpc.cronet

import kotlinx.coroutines.CancellableContinuation
import zip.trev.trevrpc.Status
import zip.trev.trevrpc.TrevRpcException
import java.nio.ByteBuffer

/**
 * Where one call stands logically, whatever its native Cronet stream is doing. A call only moves
 * forward: [Open], then optionally [RemoteTerminal], then [Settled]. [CallStateMachine] owns the
 * transitions.
 */
internal sealed interface CallState {
    /** The server's terminal status, or `null` while the call is open or when it ended without one. */
    val remoteStatus: Status?

    /** The call is running: the client may send and Cronet's callbacks are acted on. */
    data object Open : CallState {
        override val remoteStatus: Status? get() = null
    }

    /** A call that is over for sending and for Cronet's callbacks, though possibly not yet settled. */
    sealed interface Ended : CallState {
        /** Why a send on this call fails. */
        fun sendError(): TrevRpcException
    }

    /**
     * The server's terminal STATUS was decoded. Responses still drain to the reader, so the call is
     * not [Settled] yet, but nothing more can be sent and Cronet's callbacks no longer matter.
     */
    class RemoteTerminal(
        val status: Status,
    ) : Ended {
        override val remoteStatus: Status get() = status

        override fun sendError(): TrevRpcException = remoteSendError(status)
    }

    /**
     * The call is finished and its streams are closed: with [cause] when the transport, a protocol
     * violation or the caller ended it, or with `null` after a plain close or the server's end of
     * response. [remoteStatus] is the server's STATUS when one was decoded first.
     */
    class Settled(
        val cause: Throwable?,
        override val remoteStatus: Status?,
    ) : Ended {
        /**
         * Why a send fails once the call is over: the server's status when it ended the call, else
         * the transport or protocol error that ended it, else a plain close.
         */
        override fun sendError(): TrevRpcException {
            remoteStatus?.let { return remoteSendError(it) }
            return if (cause is TrevRpcException) {
                TrevRpcException(cause.status, cause)
            } else {
                TrevRpcException(Status.cancelled("request stream is closed"), cause)
            }
        }
    }
}

/**
 * A send's one write in flight: its direct [buffer], whether it half-closes, and the [continuation]
 * the send suspends on until Cronet reports the write complete.
 */
internal class PendingWrite(
    val buffer: ByteBuffer,
    val endOfStream: Boolean,
    val continuation: CancellableContinuation<Unit>,
)

/**
 * A [CallState] transition that took effect, with the write that was in flight when it did. The
 * transition took the write, so the caller owns resuming its continuation.
 */
internal class Transition<S : CallState>(
    val state: S,
    val pendingWrite: PendingWrite?,
)

/**
 * The logical call state and the one write in flight, guarded by a single lock so every transition
 * out of [CallState.Open] takes the pending write in the same critical section. The state is
 * readable without the lock: callbacks on Cronet's hot paths only compare it with [CallState.Open].
 *
 * Invariant: a write is pending only while the call is [CallState.Open]. A write completion that
 * finds no matching pending write on an open call is therefore genuinely unexpected; one that finds
 * the call over belongs to a write a transition has already taken.
 */
internal class CallStateMachine {
    private val lock = Any()
    private var pendingWrite: PendingWrite? = null

    @Volatile
    var state: CallState = CallState.Open
        private set

    /**
     * Installs [pending] as the write in flight. Returns `null` when installed, or the state that
     * refused it: an ended call, or [CallState.Open] when the send was already canceled.
     */
    fun installWrite(pending: PendingWrite): CallState? =
        synchronized(lock) {
            val current = state
            if (current !is CallState.Open || !pending.continuation.isActive) return current
            check(pendingWrite == null) { "only one Cronet write may be in flight" }
            pendingWrite = pending
            null
        }

    /** Whether [pending] is still the write in flight, so the call is still open. */
    fun isPending(pending: PendingWrite): Boolean = synchronized(lock) { pendingWrite === pending }

    /**
     * Takes the write in flight when it is the one Cronet reports complete. A `null` result with the
     * call still open means Cronet completed a write that was never issued.
     */
    fun takeCompletedWrite(
        buffer: ByteBuffer,
        endOfStream: Boolean,
    ): PendingWrite? =
        synchronized(lock) {
            val pending = pendingWrite
            if (pending == null || pending.buffer !== buffer || pending.endOfStream != endOfStream) return null
            pendingWrite = null
            pending
        }

    /** Moves an [CallState.Open] call to [CallState.RemoteTerminal], taking the write in flight. */
    fun beginRemoteTerminal(status: Status): Transition<CallState.RemoteTerminal>? =
        synchronized(lock) {
            if (state !is CallState.Open) return null
            advance(CallState.RemoteTerminal(status))
        }

    /** Settles the call from any state but [CallState.Settled], taking the write in flight. */
    fun settle(cause: Throwable?): Transition<CallState.Settled>? = synchronized(lock) { settleLocked(cause) }

    /** Settles the call only while it is [CallState.Open]. */
    fun settleIfOpen(cause: Throwable?): Transition<CallState.Settled>? =
        synchronized(lock) { if (state is CallState.Open) settleLocked(cause) else null }

    /**
     * Settles the call because the write [pending] failed or was canceled, unless a transition or
     * the write's completion already took it. Clearing the write and settling are one step, so no
     * completion can see the write gone while the call still looks open.
     */
    fun settleWrite(
        pending: PendingWrite,
        cause: Throwable,
    ): Transition<CallState.Settled>? = synchronized(lock) { if (pendingWrite === pending) settleLocked(cause) else null }

    private fun settleLocked(cause: Throwable?): Transition<CallState.Settled>? {
        val current = state
        if (current is CallState.Settled) return null
        return advance(CallState.Settled(cause, current.remoteStatus))
    }

    private fun <S : CallState> advance(next: S): Transition<S> {
        val pending = pendingWrite
        pendingWrite = null
        state = next
        return Transition(next, pending)
    }
}

private fun remoteSendError(status: Status): TrevRpcException =
    if (status.isOk) {
        TrevRpcException(Status.cancelled("the server completed the call before the request stream finished"))
    } else {
        TrevRpcException(status)
    }

/**
 * The native Cronet stream's lifecycle, with the cancel request folded in: `Unopened`, `Starting`,
 * `Started` and `Terminal`. Provider calls (`start`, `cancel`) happen outside the lock, on the
 * exchange's behalf, driven by what these methods return.
 *
 * - A cancel requested before the stream is started is remembered and issued the moment `start()`
 *   returns, because a Cronet stream cannot be canceled while it is starting.
 * - Cancel is issued at most once, and never after a terminal callback.
 * - A terminal callback that arrives while `start()` is running defers the lease release until
 *   `start()` returns, so the exchange never settles while a provider call is on the stack.
 * - Each of [beginStart] (refused), [startFailed], [startReturned] and [terminated] that reports
 *   the native stream done does so once; the exchange releases its lease then.
 */
internal class NativeStreamLifecycle {
    private val lock = Any()
    private var phase: Phase = Phase.Unopened(cancelRequested = false)

    /** What the exchange does once `start()` returned. */
    enum class AfterStart {
        /** Nothing more: the stream runs. */
        RUNNING,

        /** The stream reached a terminal callback during `start()`: release the lease. */
        FINISHED,

        /** A cancel was requested during `start()`: issue it now. */
        CANCEL,
    }

    private sealed interface Phase {
        /** The factory has not returned a stream, or has but `start()` was not begun. */
        data class Unopened(
            val cancelRequested: Boolean,
        ) : Phase

        /** `start()` is running. */
        data class Starting(
            val cancelPending: Boolean,
            val terminalSeen: Boolean,
        ) : Phase

        /** `start()` returned and no terminal callback came. */
        data class Started(
            val cancelIssued: Boolean,
        ) : Phase

        /** Nothing is left to start, cancel or wait for: the native side is done. */
        data object Terminal : Phase
    }

    /**
     * Returns whether to call the provider's `start()`. `false` means a cancel was requested while the
     * stream was not yet open, so it is abandoned unstarted and the caller releases its lease.
     */
    fun beginStart(): Boolean =
        synchronized(lock) {
            val current = phase as Phase.Unopened
            if (current.cancelRequested) {
                phase = Phase.Terminal
                false
            } else {
                phase = Phase.Starting(cancelPending = false, terminalSeen = false)
                true
            }
        }

    /** `start()` threw: nothing was started, so there is nothing to cancel. The caller releases its lease. */
    fun startFailed() {
        synchronized(lock) { phase = Phase.Terminal }
    }

    /** `start()` returned. */
    fun startReturned(): AfterStart =
        synchronized(lock) {
            val current = phase as Phase.Starting
            when {
                current.terminalSeen -> {
                    phase = Phase.Terminal
                    AfterStart.FINISHED
                }

                current.cancelPending -> {
                    phase = Phase.Started(cancelIssued = true)
                    AfterStart.CANCEL
                }

                else -> {
                    phase = Phase.Started(cancelIssued = false)
                    AfterStart.RUNNING
                }
            }
        }

    /** Returns whether the caller must issue the provider cancel now; at most once over the lifecycle. */
    fun requestCancel(): Boolean =
        synchronized(lock) {
            when (val current = phase) {
                is Phase.Unopened -> {
                    phase = current.copy(cancelRequested = true)
                    false
                }

                is Phase.Starting -> {
                    phase = current.copy(cancelPending = true)
                    false
                }

                is Phase.Started -> {
                    if (current.cancelIssued) {
                        false
                    } else {
                        phase = Phase.Started(cancelIssued = true)
                        true
                    }
                }

                Phase.Terminal -> {
                    false
                }
            }
        }

    /**
     * A terminal callback (succeeded, failed or canceled) arrived. Returns whether the caller
     * releases its lease now; during `start()` the release waits for [startReturned].
     */
    fun terminated(): Boolean =
        synchronized(lock) {
            when (val current = phase) {
                is Phase.Starting -> {
                    phase = current.copy(terminalSeen = true)
                    false
                }

                is Phase.Started -> {
                    phase = Phase.Terminal
                    true
                }

                is Phase.Unopened, Phase.Terminal -> {
                    false
                }
            }
        }
}

/**
 * Which party issues an exchange's next Cronet response read. Cronet allows one read in flight, and
 * the exchange reuses one buffer for every read, so exactly one party may issue each read.
 *
 * A completed read hands its chunk to the decoder and normally issues the next read at once, so
 * Cronet delivers the next bytes while the decoder works on the last ones. Once [limit] chunks are
 * waiting for or in decoding, the read is deferred instead, and the decoder issues it when it
 * finishes a chunk. The response channel backpressures the decoder, so the bound carries that
 * backpressure on to Cronet's reads, and from there to the stream's flow control window.
 */
internal class ResponseReadAhead(
    private val limit: Int,
) {
    init {
        require(limit > 0) { "read-ahead limit must be positive" }
    }

    private val lock = Any()
    private var inFlight = false
    private var undecoded = 0
    private var deferred = false

    /** What the exchange does after a read completed. */
    enum class AfterRead {
        /** Issue the next read now. */
        READ,

        /** Too many chunks are undecoded: the decoder issues the next read ([decoded]). */
        DEFER,

        /** The read ended the response: no more reads. */
        END,

        /** No read was in flight: Cronet completed one the exchange never issued. */
        UNEXPECTED,
    }

    /** The exchange is issuing a read. */
    fun issued() {
        synchronized(lock) { inFlight = true }
    }

    /** A read completed; its chunk is about to go to the decoder unless the result is [AfterRead.UNEXPECTED]. */
    fun completed(endOfStream: Boolean): AfterRead =
        synchronized(lock) {
            when {
                !inFlight -> {
                    AfterRead.UNEXPECTED
                }

                endOfStream -> {
                    inFlight = false
                    AfterRead.END
                }

                else -> {
                    inFlight = false
                    undecoded++
                    if (undecoded < limit) {
                        AfterRead.READ
                    } else {
                        deferred = true
                        AfterRead.DEFER
                    }
                }
            }
        }

    /**
     * The decoder finished a chunk that did not end the response. Returns whether the decoder issues
     * the read that [completed] deferred.
     */
    fun decoded(): Boolean =
        synchronized(lock) {
            undecoded--
            if (deferred) {
                deferred = false
                true
            } else {
                false
            }
        }
}

/** The shortest HTTP/2 response read [Http2ReadLength] asks for. */
internal const val HTTP2_MIN_READ_LENGTH = 256

/** The length of an exchange's first HTTP/2 response read: enough for most whole small responses. */
internal const val HTTP2_INITIAL_READ_LENGTH = 16 * 1024

/** Chromium's `kBufferTimeMs`: the least an HTTP/2 read waits once it batches arriving data. */
internal const val HTTP2_READ_BATCH_NANOS = 1_000_000L

/**
 * How many bytes an exchange's next HTTP/2 response read asks for.
 *
 * Cronet's HTTP/2 bidirectional stream batches a pending read: when data arrives it waits 1 ms, and
 * again for as long as more data keeps arriving, until the queued bytes reach the read's length
 * (Chromium's `BidirectionalStreamSpdyImpl::ShouldWaitForMoreBufferedData`). With the whole buffer
 * as the length, a stream of small messages a millisecond or less apart waited for 64 KiB. So the
 * length adapts to what each full read says, by when it completed after it was issued:
 *
 * - Within the batching time: the data was already queued, so the reader is behind, and the next
 *   read asks for twice as much, up to [capacity]. Doubling rather than jumping to the whole buffer
 *   keeps a moment's backlog on a fast stream from making its next read wait for 64 KiB.
 * - Only after the batching time: Cronet held the data until the length filled, so the next read
 *   asks for what arrived in one batching time at that read's rate, at least
 *   [HTTP2_MIN_READ_LENGTH]. Cronet then holds a read for about a millisecond's data. The time
 *   also counts any pause before the first byte, which Cronet does not report, so that rate is a
 *   lower bound, and one read shrinks the length by at most half: a burst after an idle pause
 *   still reads in large pieces, and a steady stream reaches its length in a few reads.
 * - A short read says nothing: a pause in the data ended the batching, and the length stays.
 *
 * The first read asks for [HTTP2_INITIAL_READ_LENGTH], so a small response needs no second read.
 * One read is in flight at a time ([ResponseReadAhead]), so [issued] and [completed] alternate.
 */
internal class Http2ReadLength(
    private val capacity: Int,
) {
    private val minimum = minOf(capacity, HTTP2_MIN_READ_LENGTH)

    /** The length of the next read. */
    @Volatile
    var length = minOf(capacity, HTTP2_INITIAL_READ_LENGTH)
        private set

    @Volatile
    private var issuedAt = 0L

    /** A read of [length] bytes is being issued at [now], in [System.nanoTime] terms. */
    fun issued(now: Long) {
        issuedAt = now
    }

    /** The read issued last completed with [bytes] bytes at [now], before its callback waited. */
    fun completed(
        bytes: Int,
        now: Long,
    ) {
        if (bytes < length) return
        val elapsed = now - issuedAt
        length =
            if (elapsed < HTTP2_READ_BATCH_NANOS) {
                minOf(capacity, length * 2)
            } else {
                val rate = bytes.toLong() * HTTP2_READ_BATCH_NANOS / elapsed
                maxOf(rate, length / 2L).coerceIn(minimum.toLong(), capacity.toLong()).toInt()
            }
    }
}
