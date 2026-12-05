package zip.trev.trevrpc.cronet

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import zip.trev.trevrpc.Code
import zip.trev.trevrpc.FrameType
import zip.trev.trevrpc.Priority
import zip.trev.trevrpc.ResponseFrame
import zip.trev.trevrpc.RpcClientStream
import zip.trev.trevrpc.RpcKind
import zip.trev.trevrpc.RpcRequest
import zip.trev.trevrpc.RpcStatus
import zip.trev.trevrpc.Status
import zip.trev.trevrpc.TrevRpcException
import zip.trev.trevrpc.WireCodec
import zip.trev.trevrpc.encodeFrame
import java.nio.ByteBuffer
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock
import kotlin.random.Random
import kotlin.time.Duration.Companion.seconds

/**
 * Bounded multi-threaded races of a real [Http3Exchange] against a fake Cronet stream. The
 * interleavings cannot be pinned by a hook, because the state machines make the harmful ones
 * impossible by construction (see [ExchangeStateTest] for the deterministic checks); these runs
 * confirm that nothing outside them reintroduces one.
 */
class Http3ExchangeStressTest {
    /** A thread-safe fake stream: Cronet's callbacks and the exchange's calls arrive on different threads. */
    private class RacingStream : DuplexStream {
        lateinit var callback: DuplexCallback
        val cancelCalls = AtomicInteger()
        val writes = ConcurrentLinkedQueue<Pair<ByteBuffer, Boolean>>()
        val startEntered = CountDownLatch(1)

        @Volatile var startGate: CountDownLatch? = null

        override fun start() {
            startEntered.countDown()
            startGate?.let { check(it.await(5, TimeUnit.SECONDS)) { "start gate timed out" } }
        }

        override fun read(buffer: ByteBuffer) = Unit

        override fun write(
            buffer: ByteBuffer,
            endOfStream: Boolean,
        ) {
            writes.add(buffer to endOfStream)
        }

        override fun flush() = Unit

        override fun cancel() {
            cancelCalls.incrementAndGet()
            callback.onCanceled(this)
        }
    }

    private class RacingFactory : DuplexStreamFactory {
        val stream = RacingStream()
        val opened = CountDownLatch(1)

        override fun open(
            callback: DuplexCallback,
            priority: Priority?,
        ): DuplexStream {
            stream.callback = callback
            opened.countDown()
            return stream
        }
    }

    private fun streamRequest() = RpcRequest("/example.Service/Stream", kindValue = RpcKind.BIDIRECTIONAL_STREAMING.value)

    private fun RacingStream.awaitWrite(): Pair<ByteBuffer, Boolean> {
        val deadline = System.nanoTime() + 5_000_000_000L
        while (System.nanoTime() < deadline) {
            writes.poll()?.let { return it }
            Thread.onSpinWait()
        }
        error("the exchange issued no write")
    }

    private fun RacingStream.completeWrite(write: Pair<ByteBuffer, Boolean>) {
        write.first.position(write.first.limit())
        callback.onWrite(this, write.first, write.second)
    }

    /**
     * A caller cancels a send while Cronet completes its write. Cancellation must reach `receive()`
     * as cancellation, never as the INTERNAL "unexpected request write" a completion that outran the
     * cancel handler used to produce, before the call state settled in one step.
     */
    @Test
    fun `cancelling a send while Cronet completes its write never surfaces as an internal error`() =
        runBlocking {
            val iterations = 1500
            val internal = AtomicInteger()
            val cancelled = AtomicInteger()
            val completedFirst = AtomicInteger()
            val unexpected = ConcurrentLinkedQueue<Throwable>()
            RaceThreads(2).use { threads ->
                repeat(iterations) {
                    val factory = RacingFactory()
                    val transport =
                        Http3RpcTransport(
                            factory,
                            CronetTransportOptions(closeTimeout = 3.seconds),
                            Dispatchers.Default,
                            shutdownContext = Dispatchers.Default,
                        )
                    val opening = async(Dispatchers.Default) { transport.openStream(streamRequest()) }
                    assertTrue(factory.opened.await(5, TimeUnit.SECONDS))
                    assertTrue(factory.stream.startEntered.await(5, TimeUnit.SECONDS))
                    factory.stream.callback.onReady(factory.stream)
                    factory.stream.completeWrite(factory.stream.awaitWrite())
                    val stream: RpcClientStream = opening.await()

                    // A send cancelled after its write completed may still finish normally (as cancelled),
                    // leaving the exchange open; only a send that threw cancellation must fail the call.
                    val sendThrewCancellation = AtomicBoolean(false)
                    val send =
                        launch(Dispatchers.Default) {
                            try {
                                stream.send(byteArrayOf(1))
                            } catch (error: CancellationException) {
                                sendThrewCancellation.set(true)
                                throw error
                            }
                        }
                    val write = factory.stream.awaitWrite()
                    threads.round({ factory.stream.completeWrite(write) }, { send.cancel() })
                    send.join()

                    if (sendThrewCancellation.get()) {
                        val failure = runCatching { withTimeout(5_000) { stream.receive() } }.exceptionOrNull()
                        when {
                            failure is TrevRpcException && failure.status.code == Code.INTERNAL -> internal.incrementAndGet()
                            failure is CancellationException && failure !is TimeoutCancellationException -> cancelled.incrementAndGet()
                            else -> unexpected.add(failure ?: AssertionError("receive() returned after a canceled send"))
                        }
                    } else {
                        completedFirst.incrementAndGet()
                    }
                    runCatching { stream.close(null) }
                    transport.close()
                }
            }
            assertEquals(0, internal.get(), "canceled sends that surfaced INTERNAL")
            assertTrue(unexpected.isEmpty(), "unexpected outcomes: $unexpected")
            assertEquals(iterations, cancelled.get() + completedFirst.get())
        }

    /**
     * Close, a terminal callback during `start()` and the end of `start()` race. Every lease settles
     * so close completes, the native stream is canceled at most once, and never after it reported a
     * terminal callback during start; a stream that did not terminate is canceled exactly once.
     */
    @Test
    fun `start racing close and a terminal callback settles every lease and cancels at most once`() =
        runBlocking {
            val random = Random(42)
            RaceThreads(3).use { threads ->
                repeat(300) { iteration ->
                    val factory = RacingFactory()
                    val gate = CountDownLatch(1)
                    factory.stream.startGate = gate
                    val transport =
                        Http3RpcTransport(
                            factory,
                            CronetTransportOptions(closeTimeout = 2.seconds),
                            Dispatchers.Default,
                            shutdownContext = Dispatchers.Default,
                        )
                    val opening = async(Dispatchers.Default) { runCatching { transport.openStream(streamRequest()) } }
                    assertTrue(factory.stream.startEntered.await(5, TimeUnit.SECONDS))

                    val terminalDuringStart = random.nextBoolean()
                    val delayGate = random.nextBoolean()
                    val terminatorDone = CountDownLatch(1)
                    threads.round(
                        { runBlocking { runCatching { transport.close() } } },
                        {
                            try {
                                if (terminalDuringStart) factory.stream.callback.onFailed(factory.stream, RuntimeException("net::ERR"))
                            } finally {
                                terminatorDone.countDown()
                            }
                        },
                        {
                            // start() returns only after the terminal callback, if any, was delivered.
                            check(terminatorDone.await(5, TimeUnit.SECONDS)) { "the terminal callback did not return" }
                            if (delayGate) Thread.sleep(2)
                            gate.countDown()
                        },
                    )
                    val result = withTimeout(10_000) { opening.await() }
                    assertTrue(result.isFailure, "iteration $iteration: the call opened on a closed channel")

                    withTimeout(10_000) { transport.close() }
                    val context = "iteration $iteration terminalDuringStart=$terminalDuringStart"
                    assertEquals(0, transport.activeExchangeCount, "leases left behind: $context")
                    assertEquals(if (terminalDuringStart) 0 else 1, factory.stream.cancelCalls.get(), "native cancels: $context")
                }
            }
        }

    /**
     * A fake stream that checks reads as Cronet does: one at a time and none after cancel
     * (`Unexpected read attempt.`), and the buffer left alone while its read is in flight (`ByteBuffer
     * modified externally during read`). [serve] answers reads on its own thread, which also delivers
     * the callbacks, as Cronet's network thread and the serial callback executor would.
     */
    private class CronetLikeStream(
        private val chunks: List<ByteArray>,
    ) : DuplexStream {
        lateinit var callback: DuplexCallback
        val violations = ConcurrentLinkedQueue<String>()
        val writes = ConcurrentLinkedQueue<Pair<ByteBuffer, Boolean>>()
        val startEntered = CountDownLatch(1)
        private val lock = ReentrantLock()
        private val changed = lock.newCondition()
        private var pending: ByteBuffer? = null
        private var pendingPosition = 0
        private var pendingLimit = 0
        private var canceled = false
        private val terminal = AtomicBoolean(false)

        override fun start() {
            startEntered.countDown()
        }

        override fun read(buffer: ByteBuffer) {
            lock.withLock {
                if (canceled || pending != null) throw IllegalStateException("Unexpected read attempt.")
                pending = buffer
                pendingPosition = buffer.position()
                pendingLimit = buffer.limit()
                changed.signalAll()
            }
        }

        override fun write(
            buffer: ByteBuffer,
            endOfStream: Boolean,
        ) {
            writes.add(buffer to endOfStream)
        }

        override fun flush() = Unit

        override fun cancel() {
            lock.withLock {
                canceled = true
                changed.signalAll()
            }
            if (terminal.compareAndSet(false, true)) callback.onCanceled(this)
        }

        /** Answers each read with the next chunk, then with the end of the stream, unless canceled first. */
        fun serve() {
            for (index in 0..chunks.size) {
                val buffer =
                    lock.withLock {
                        val deadline = System.nanoTime() + 5_000_000_000L
                        while (pending == null && !canceled) {
                            val left = deadline - System.nanoTime()
                            if (left <= 0) {
                                violations.add("no read was issued for chunk $index")
                                return
                            }
                            changed.awaitNanos(left)
                        }
                        if (canceled) return
                        val buffer = checkNotNull(pending)
                        if (buffer.position() != pendingPosition || buffer.limit() != pendingLimit) {
                            violations.add("ByteBuffer modified externally during read of chunk $index")
                        }
                        pending = null
                        buffer
                    }
                if (index < chunks.size) buffer.put(chunks[index])
                callback.onRead(this, buffer, index == chunks.size, System.nanoTime())
            }
            if (terminal.compareAndSet(false, true)) callback.onSucceeded(this)
        }
    }

    /**
     * A response streamed one message per read, ending with a read that carries the last message
     * and the STATUS, to a reader the one-frame response channel holds back. The decoder issues the
     * reads the read-ahead deferred while Cronet's callback thread copies the last read, and cancels
     * the stream once it decodes the STATUS while that thread asks for the next read. Every call must
     * end with every message and its OK status, with no read Cronet would reject or find modified.
     */
    @Test
    fun `reads racing the decoder never reuse a buffer early or fail a call that has its status`() =
        runBlocking {
            val messages = 40
            val chunks =
                (1 until messages).map { encodeFrame(FrameType.MESSAGE, byteArrayOf(it.toByte())) } +
                    (encodeFrame(FrameType.MESSAGE, byteArrayOf(messages.toByte())) + statusFrame(Status.ok()))
            val network = Executors.newSingleThreadExecutor { Thread(it, "cronet-network").apply { isDaemon = true } }
            try {
                repeat(300) { iteration ->
                    val stream = CronetLikeStream(chunks)
                    val factory =
                        object : DuplexStreamFactory {
                            override fun open(
                                callback: DuplexCallback,
                                priority: Priority?,
                            ): DuplexStream = stream.also { it.callback = callback }
                        }
                    val transport =
                        Http3RpcTransport(
                            factory,
                            CronetTransportOptions(responseChannelCapacity = 1, closeTimeout = 3.seconds),
                            Dispatchers.Default,
                            shutdownContext = Dispatchers.Default,
                        )
                    val opening = async(Dispatchers.Default) { transport.openStream(streamRequest()) }
                    assertTrue(stream.startEntered.await(5, TimeUnit.SECONDS))
                    stream.callback.onReady(stream)
                    val write = stream.writes.awaitFirst()
                    write.first.position(write.first.limit())
                    stream.callback.onWrite(stream, write.first, write.second)
                    val call = opening.await()
                    stream.callback.onHeaders(stream, ResponseHeaders(200, listOf("Content-Type" to TREV_RPC_CONTENT_TYPE)))
                    val served = network.submit(stream::serve)

                    val received = mutableListOf<Int>()
                    val outcome =
                        runCatching {
                            withTimeout(10_000) {
                                while (true) {
                                    when (val frame = call.receive() ?: break) {
                                        is ResponseFrame.Message -> received += frame.body.single().toInt()
                                        is ResponseFrame.Status -> assertEquals(Code.OK, frame.status.code)
                                        else -> Unit
                                    }
                                }
                            }
                        }
                    served.get(10, TimeUnit.SECONDS)
                    val context = "iteration $iteration"
                    assertTrue(outcome.isSuccess, "$context: the call failed: ${outcome.exceptionOrNull()}")
                    assertEquals((1..messages).toList(), received, context)
                    assertTrue(stream.violations.isEmpty(), "$context: ${stream.violations}")
                    runCatching { call.close(null) }
                    withTimeout(10_000) { transport.close() }
                }
            } finally {
                network.shutdownNow()
            }
        }

    private fun ConcurrentLinkedQueue<Pair<ByteBuffer, Boolean>>.awaitFirst(): Pair<ByteBuffer, Boolean> {
        val deadline = System.nanoTime() + 5_000_000_000L
        while (System.nanoTime() < deadline) {
            poll()?.let { return it }
            Thread.onSpinWait()
        }
        error("the exchange issued no write")
    }

    private fun statusFrame(status: Status): ByteArray = encodeFrame(FrameType.STATUS, WireCodec.encode(RpcStatus.fromStatus(status)))
}
