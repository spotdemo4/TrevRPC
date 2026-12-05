package zip.trev.trevrpc.cronet

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import org.chromium.net.BidirectionalStream
import org.chromium.net.CronetEngine
import org.chromium.net.CronetException
import org.chromium.net.UrlResponseInfo
import zip.trev.trevrpc.Priority
import zip.trev.trevrpc.RpcChannel
import zip.trev.trevrpc.Status
import zip.trev.trevrpc.TrevRpcException
import java.nio.ByteBuffer
import java.util.concurrent.Executor
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicLong
import kotlin.coroutines.CoroutineContext

/**
 * Cronet channel factory.
 *
 * The published transport is a JVM 17 API JAR and does not select or bundle a Cronet provider. The
 * caller selects and owns the provider, [CronetEngine], and callback [Executor]. TrevRPC
 * never shuts down either borrowed resource. A successful [RpcChannel.close] proves that all TrevRPC
 * exchanges settled logically, reached a terminal Cronet callback, returned from every provider call,
 * and drained their serialized callback queue; only then may the caller shut down the engine and
 * executor. A failed or timed-out close does not prove that either borrowed resource is quiescent.
 *
 * Build the engine with [addTrevRpcQuicHint] for the same origin, or Cronet uses HTTP/2 until a
 * response's `Alt-Svc` tells it the server speaks HTTP/3.
 *
 * The channel is a [CronetChannel], which also tells which HTTP version Cronet used, HTTP/3 or its
 * silent fallback to HTTP/2; a call reports its own through [zip.trev.trevrpc.CallOptions.onProtocol]
 * and the `protocol` of its call object.
 */
object CronetRpcChannel {
    fun create(
        engine: CronetEngine,
        origin: String,
        callbackExecutor: Executor,
        options: CronetTransportOptions = CronetTransportOptions(),
        coroutineContext: CoroutineContext = Dispatchers.IO,
    ): CronetChannel {
        val containedExecutor = DrainableSerialExecutor(callbackExecutor)
        return Http3RpcTransport(
            CronetDuplexStreamFactory(engine, CronetOrigin.parse(origin).rpcUrl, containedExecutor),
            options,
            coroutineContext,
            containedExecutor,
        )
    }
}

internal interface CallbackDrain {
    suspend fun barrier()

    /** Starts recording when callbacks are handed over, which HTTP/2 reads need ([Http2ReadLength]). */
    fun timeCallbacks() = Unit
}

internal object ImmediateCallbackDrain : CallbackDrain {
    override suspend fun barrier() = Unit
}

/** Isolates synchronous provider calls so coroutine timeout does not structurally await them. */
internal object DetachedExternalCalls : CoroutineDispatcher() {
    private val threadId = AtomicLong()
    private val executor =
        Executors.newCachedThreadPool { command ->
            Thread(command, "trevrpc-cronet-external-${threadId.incrementAndGet()}").apply { isDaemon = true }
        }

    override fun dispatch(
        context: CoroutineContext,
        block: Runnable,
    ) {
        executor.execute(block)
    }

    fun dispatch(action: () -> Unit) {
        executor.execute(action)
    }

    suspend fun await(action: () -> Unit) {
        val outcome = CompletableDeferred<Result<Unit>>()
        dispatch { outcome.complete(runCatching(action)) }
        outcome.await().getOrThrow()
    }
}

/** Serializes Cronet callbacks without taking ownership of the caller's executor. */
internal class DrainableSerialExecutor(
    private val delegate: Executor,
) : Executor,
    CallbackDrain {
    private val lock = Any()
    private val tasks = ArrayDeque<QueuedTask>()
    private var workerRunning = false

    /**
     * When the running task was handed to this executor, in [System.nanoTime] terms, or 0 before
     * [timeCallbacks]. Cronet hands a callback over from its network thread the moment the operation
     * completes, so this is when a read completed, without the time the callback then waited for the
     * executor. Read it only from the running task.
     */
    var runningTaskEnqueuedAt = 0L
        private set

    /** Off until a channel's first HTTP/2 response: a channel that only uses HTTP/3 never reads the clock. */
    @Volatile
    private var timed = false

    override fun timeCallbacks() {
        timed = true
    }

    private class QueuedTask(
        val command: Runnable,
        val enqueuedAt: Long,
    )

    override fun execute(command: Runnable) {
        val enqueuedAt = if (timed) System.nanoTime() else 0L
        synchronized(lock) {
            tasks.addLast(QueuedTask(command, enqueuedAt))
            if (workerRunning) return
            workerRunning = true
            try {
                // Hold the reentrant monitor until submission is accepted or rejected so another
                // callback cannot return successfully and then be discarded by this submission.
                delegate.execute(::drainTasks)
            } catch (error: Throwable) {
                workerRunning = false
                tasks.clear()
                throw error
            }
        }
    }

    override suspend fun barrier() {
        val reached = CompletableDeferred<Unit>()
        try {
            DetachedExternalCalls.await {
                val submitWorker =
                    synchronized(lock) {
                        tasks.addLast(QueuedTask({ reached.complete(Unit) }, 0L))
                        if (workerRunning) {
                            false
                        } else {
                            workerRunning = true
                            true
                        }
                    }
                if (submitWorker) delegate.execute(::drainTasks)
            }
        } catch (error: CancellationException) {
            throw error
        } catch (error: Throwable) {
            DetachedExternalCalls.dispatch {
                synchronized(lock) {
                    workerRunning = false
                    tasks.clear()
                }
            }
            throw TrevRpcException(Status.unavailable("Cronet callback executor rejected the drain barrier"), error)
        }
        reached.await()
    }

    private fun drainTasks() {
        while (true) {
            val task =
                synchronized(lock) {
                    if (tasks.isEmpty()) {
                        workerRunning = false
                        return
                    }
                    tasks.removeFirst()
                }
            runningTaskEnqueuedAt = task.enqueuedAt
            runCatching(task.command::run)
        }
    }
}

internal class CronetDuplexStreamFactory(
    private val engine: CronetEngine,
    private val url: String,
    private val executor: DrainableSerialExecutor,
) : DuplexStreamFactory {
    /**
     * Cronet hides the QUIC stream, so a call's priority goes in RFC 9218's `priority` request
     * header, which the server's HTTP/3 stack may apply to the stream, as well as in the REQUEST.
     */
    override fun open(
        callback: DuplexCallback,
        priority: Priority?,
    ): DuplexStream {
        val cronetCallback = CronetCallback(callback, executor)
        val builder =
            engine
                .newBidirectionalStreamBuilder(url, cronetCallback, executor)
                .setHttpMethod("POST")
                .addHeader("Content-Type", TREV_RPC_CONTENT_TYPE)
        if (priority != null) builder.addHeader("priority", priorityHeader(priority))
        return CronetDuplexStream(builder.build()).also(cronetCallback::attach)
    }
}

/**
 * RFC 9218's `priority` field value of [priority], a Structured Fields dictionary: `u=N`, with `, i`
 * for an incremental call.
 */
internal fun priorityHeader(priority: Priority): String = if (priority.incremental) "u=${priority.urgency}, i" else "u=${priority.urgency}"

private class CronetDuplexStream(
    private val stream: BidirectionalStream,
) : DuplexStream {
    override fun start() = stream.start()

    override fun read(buffer: ByteBuffer) = stream.read(buffer)

    override fun write(
        buffer: ByteBuffer,
        endOfStream: Boolean,
    ) = stream.write(buffer, endOfStream)

    override fun flush() = stream.flush()

    override fun cancel() = stream.cancel()
}

private class CronetCallback(
    private val callback: DuplexCallback,
    private val executor: DrainableSerialExecutor,
) : BidirectionalStream.Callback() {
    private lateinit var facade: CronetDuplexStream

    fun attach(stream: CronetDuplexStream) {
        facade = stream
    }

    override fun onStreamReady(stream: BidirectionalStream) = dispatch { callback.onReady(facade) }

    override fun onResponseHeadersReceived(
        stream: BidirectionalStream,
        info: UrlResponseInfo,
    ) = dispatch {
        callback.onHeaders(
            facade,
            ResponseHeaders(
                info.httpStatusCode,
                info.allHeadersAsList.map { it.key to it.value },
                httpProtocolOf(info.negotiatedProtocol),
            ),
        )
    }

    override fun onReadCompleted(
        stream: BidirectionalStream,
        info: UrlResponseInfo,
        buffer: ByteBuffer,
        endOfStream: Boolean,
    ) = dispatch {
        // A read handed over before the channel's callbacks were timed has no time: now is close.
        val completedAt = executor.runningTaskEnqueuedAt.takeIf { it != 0L } ?: System.nanoTime()
        callback.onRead(facade, buffer, endOfStream, completedAt)
    }

    override fun onWriteCompleted(
        stream: BidirectionalStream,
        info: UrlResponseInfo?,
        buffer: ByteBuffer,
        endOfStream: Boolean,
    ) = dispatch { callback.onWrite(facade, buffer, endOfStream) }

    override fun onSucceeded(
        stream: BidirectionalStream,
        info: UrlResponseInfo,
    ) = dispatch { callback.onSucceeded(facade) }

    override fun onFailed(
        stream: BidirectionalStream,
        info: UrlResponseInfo?,
        error: CronetException,
    ) = dispatch { callback.onFailed(facade, error) }

    override fun onCanceled(
        stream: BidirectionalStream,
        info: UrlResponseInfo?,
    ) = dispatch { callback.onCanceled(facade) }

    private fun dispatch(action: () -> Unit) {
        try {
            action()
        } catch (error: Throwable) {
            if (::facade.isInitialized) runCatching { callback.onCallbackFailure(facade, error) }
        }
    }
}
