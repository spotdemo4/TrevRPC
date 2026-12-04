package zip.trev.trevrpc.interop

import android.os.Bundle
import androidx.test.platform.app.InstrumentationRegistry
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.chromium.net.CronetEngine
import org.chromium.net.CronetException
import org.chromium.net.UrlRequest
import org.chromium.net.UrlResponseInfo
import org.junit.Test
import trevrpc.interop.v1.EchoClient
import trevrpc.interop.v1.Interop.EchoRequest
import zip.trev.trevrpc.CallOptions
import zip.trev.trevrpc.Metadata
import zip.trev.trevrpc.RpcChannel
import zip.trev.trevrpc.TrevRpcException
import zip.trev.trevrpc.cronet.CronetRpcChannel
import zip.trev.trevrpc.cronet.CronetTransportOptions
import zip.trev.trevrpc.cronet.addTrevRpcQuicHint
import zip.trev.trevrpc.interop.bench.BenchConfig
import zip.trev.trevrpc.interop.bench.BenchException
import zip.trev.trevrpc.interop.bench.SystemBenchClock
import zip.trev.trevrpc.interop.bench.calls
import zip.trev.trevrpc.interop.bench.measure
import zip.trev.trevrpc.interop.bench.summarize
import zip.trev.trevrpc.interop.bench.workloads
import java.nio.ByteBuffer
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executor
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import kotlin.time.Duration.Companion.seconds

/**
 * The load benchmark's Android client (bench/README.md, "Client"): runs one cell over Cronet against
 * the server at `https://<host>:<port>`, and reports the result line as the `trevrpc-bench` status
 * of [REPORT_CODE]. The host's `trevrpc-bench-android` runs it alone, with `-e class`, and passes
 * `host` and `port` and the cell's arguments (see [BenchConfig]). The device must trust the
 * server's certificate.
 *
 * Before the warmup, a first call checks that the server answers, and a request on the same engine
 * that it answers over the transport asked for: Cronet falls back to HTTP/2 silently where UDP is
 * blocked. A failure there says `could not connect`, which the runner retries, as for every bench
 * client.
 */
class BenchTest {
    @Test
    fun bench() {
        val arguments = InstrumentationRegistry.getArguments()
        val config = BenchConfig.parse { arguments.getString(it) }
        val host = requireNotNull(arguments.getString("host")) { "the host argument is required" }
        val port = requireNotNull(arguments.getString("port")?.toIntOrNull()) { "the port argument is required" }
        val http3 = config.transport == "http3"
        val origin = "https://$host:$port"
        val builder =
            CronetEngine
                .Builder(InstrumentationRegistry.getInstrumentation().targetContext)
                .enableQuic(http3)
                .enableHttp2(true)
        if (http3) builder.addTrevRpcQuicHint(origin)
        val engine = builder.build()
        val executor = Executors.newFixedThreadPool(2)
        val pad = Metadata.of(PAD_KEY to "x".repeat(config.metadataSize).encodeToByteArray())
        val connectionScope = config.metadataScope == "connection" && config.metadataSize > 0
        val callScope = config.metadataScope == "call" && config.metadataSize > 0
        val channel =
            CronetRpcChannel.create(
                engine,
                origin,
                executor,
                CronetTransportOptions(connectionMetadata = if (connectionScope) pad else Metadata.EMPTY),
            )
        val result =
            runCatching {
                val echo = EchoClient(channel, CallOptions(metadata = if (callScope) pad else Metadata.EMPTY))
                runBlocking(Dispatchers.Default) {
                    connect(echo, engine, "$origin/trevrpc", executor, if (http3) "h3" else "h2")
                    val clock = SystemBenchClock
                    val measured = coroutineScope { measure(config, workloads(config, echo.calls(), this, clock), clock) }
                    summarize(config, measured, clock.unixMicros(measured.window.start))
                }
            }
        val cleanup = release(channel, engine, executor)
        // The run's own failure is the reason bench.py reports, and run.py retries by; a failed
        // cleanup goes with it as suppressed.
        result.exceptionOrNull()?.let { error ->
            cleanup?.let(error::addSuppressed)
            throw error
        }
        cleanup?.let { throw it }
        InstrumentationRegistry.getInstrumentation().sendStatus(REPORT_CODE, Bundle().apply { putString(RESULT_KEY, result.getOrThrow()) })
    }

    /**
     * Closes the channel, then releases the engine and the executor it borrows, each even when a
     * step before it failed. Returns the first failure, with any later ones suppressed in it.
     */
    private fun release(
        channel: RpcChannel,
        engine: CronetEngine,
        executor: ExecutorService,
    ): Throwable? {
        var failure: Throwable? = null

        fun step(action: () -> Unit) {
            try {
                action()
            } catch (error: Throwable) {
                failure?.addSuppressed(error) ?: run { failure = error }
            }
        }
        step { runBlocking { withTimeout(10.seconds) { channel.close() } } }
        step { engine.shutdown() }
        step {
            executor.shutdown()
            check(executor.awaitTermination(10, TimeUnit.SECONDS)) { "Cronet callback executor did not terminate" }
        }
        return failure
    }

    private companion object {
        /** The status code of the result, as androidx.benchmark reports its results. */
        const val REPORT_CODE = 2
        const val RESULT_KEY = "trevrpc-bench"
        const val PAD_KEY = "bench-pad"
        val CONNECT_TIMEOUT = 10.seconds
    }

    /**
     * Makes a first call, and checks that the server at [url] answers a request on [engine] over
     * [protocol]; throws [BenchException] saying `could not connect` if either fails.
     */
    private suspend fun connect(
        echo: EchoClient,
        engine: CronetEngine,
        url: String,
        executor: Executor,
        protocol: String,
    ) {
        val probe = EchoRequest.newBuilder().setMessage("probe").build()
        try {
            echo.unary(probe) { copy(timeout = CONNECT_TIMEOUT) }
        } catch (error: TrevRpcException) {
            throw BenchException("could not connect: ${error.message}")
        }
        val negotiated =
            try {
                negotiatedProtocol(engine, url, executor)
            } catch (error: Exception) {
                throw BenchException("could not connect: the protocol check failed: $error")
            }
        if (negotiated != protocol) {
            throw BenchException("connected over ${negotiated.ifEmpty { "an unknown protocol" }}, want $protocol")
        }
    }

    /** The protocol Cronet negotiated for a GET of [url], whatever the server answers it with. */
    private fun negotiatedProtocol(
        engine: CronetEngine,
        url: String,
        executor: Executor,
    ): String {
        val protocol = CompletableFuture<String>()
        val callback =
            object : UrlRequest.Callback() {
                override fun onRedirectReceived(
                    request: UrlRequest,
                    info: UrlResponseInfo,
                    newLocationUrl: String,
                ) {
                    protocol.complete(info.negotiatedProtocol)
                    request.cancel()
                }

                override fun onResponseStarted(
                    request: UrlRequest,
                    info: UrlResponseInfo,
                ) {
                    protocol.complete(info.negotiatedProtocol)
                    request.cancel()
                }

                override fun onReadCompleted(
                    request: UrlRequest,
                    info: UrlResponseInfo,
                    byteBuffer: ByteBuffer,
                ) = Unit

                override fun onSucceeded(
                    request: UrlRequest,
                    info: UrlResponseInfo,
                ) {
                    protocol.complete(info.negotiatedProtocol)
                }

                override fun onFailed(
                    request: UrlRequest,
                    info: UrlResponseInfo?,
                    error: CronetException,
                ) {
                    protocol.completeExceptionally(error)
                }

                override fun onCanceled(
                    request: UrlRequest,
                    info: UrlResponseInfo?,
                ) {
                    protocol.completeExceptionally(IllegalStateException("the request was canceled"))
                }
            }
        val request = engine.newUrlRequestBuilder(url, callback, executor).build()
        request.start()
        try {
            return protocol.get(CONNECT_TIMEOUT.inWholeMilliseconds, TimeUnit.MILLISECONDS)
        } catch (error: TimeoutException) {
            request.cancel()
            throw error
        } catch (error: ExecutionException) {
            throw error.cause ?: error
        }
    }
}
