package zip.trev.trevrpc.interop

import android.os.Bundle
import androidx.test.platform.app.InstrumentationRegistry
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.chromium.net.CronetEngine
import org.junit.Test
import trevrpc.interop.v1.EchoClient
import trevrpc.interop.v1.Interop.EchoRequest
import trevrpc.interop.v1.InteropValidationRules
import trevrpc.interop.v1.ValidationBenchClient
import trevrpc.interop.v1.ValidationBenchValidationRules
import zip.trev.llc.protovalidatejavalite.Validator
import zip.trev.trevrpc.CallOptions
import zip.trev.trevrpc.HttpProtocol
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
import zip.trev.trevrpc.protovalidate.ProtovalidateValidator
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.time.Duration.Companion.seconds

/**
 * The load benchmark's Android client (bench/README.md, "Client"): runs one cell over Cronet against
 * the server at `https://<host>:<port>`, and reports the result line as the `trevrpc-bench` status
 * of [REPORT_CODE]. The host's `trevrpc-bench-android` runs it alone, with `-e class`, and passes
 * `host` and `port` and the cell's arguments (see [BenchConfig]). The device must trust the
 * server's certificate.
 *
 * Before the warmup, a first call checks that the server answers and that it answers over the
 * transport asked for, which the call reports as its [HttpProtocol]: Cronet falls back to HTTP/2
 * silently where UDP is blocked. A failure there says `could not connect`, which the runner
 * retries, as for every bench client.
 *
 * With `client-validation` on, the channel checks every request against its `buf.validate` rules
 * with protovalidate-javalite before sending it, as an app with client-side validation does: the
 * rules of `interop.proto` and `validation_bench.proto`, which protoc-gen-protovalidate-javalite
 * compiled with the client.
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
                CronetTransportOptions(
                    connectionMetadata = if (connectionScope) pad else Metadata.EMPTY,
                    validator = if (config.clientValidation) VALIDATOR else null,
                ),
            )
        val result =
            runCatching {
                val options = CallOptions(metadata = if (callScope) pad else Metadata.EMPTY)
                val echo = EchoClient(channel, options)
                val validationBench = ValidationBenchClient(channel, options)
                runBlocking(Dispatchers.Default) {
                    connect(echo, if (http3) HttpProtocol.HTTP3 else HttpProtocol.HTTP2)
                    val clock = SystemBenchClock
                    val measured =
                        coroutineScope {
                            val workloads =
                                workloads(
                                    config,
                                    echo.calls(),
                                    this,
                                    clock,
                                ) { message -> validationBench.calls(config.validation, message) }
                            measure(config, workloads, clock)
                        }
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

        /** The client-side validator, which plans each request type's rules once, for the whole process. */
        val VALIDATOR by lazy {
            ProtovalidateValidator(
                Validator.fromEncoded(listOf(InteropValidationRules.encoded(), ValidationBenchValidationRules.encoded())),
            )
        }
    }

    /**
     * Makes a first call, and checks that the server answers it over [want], which the call itself
     * reports: Cronet falls back to HTTP/2 silently where UDP is blocked. Throws [BenchException]
     * saying `could not connect` if the call fails or does not say what it went over.
     */
    private suspend fun connect(
        echo: EchoClient,
        want: HttpProtocol,
    ) {
        val probe = EchoRequest.newBuilder().setMessage("probe").build()
        var reported: HttpProtocol? = null
        try {
            echo.unary(probe) { copy(timeout = CONNECT_TIMEOUT, onProtocol = { reported = it }) }
        } catch (error: TrevRpcException) {
            throw BenchException("could not connect: ${error.message}")
        }
        val connected = reported ?: throw BenchException("could not connect: the first call did not report its protocol")
        if (connected != want) throw BenchException("connected over ${connected.transportName}, want ${want.transportName}")
    }
}
