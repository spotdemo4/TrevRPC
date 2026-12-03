@file:OptIn(ExperimentalCoroutinesApi::class)

package zip.trev.trevrpc.interop.bench

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.takeWhile
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.TestCoroutineScheduler
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import trevrpc.interop.v1.Interop.EchoRequest
import trevrpc.interop.v1.Interop.EchoResponse
import zip.trev.trevrpc.Code
import zip.trev.trevrpc.Status
import zip.trev.trevrpc.TrevRpcException

/** The test scheduler's virtual time, which `delay` advances. */
private class VirtualClock(
    private val scheduler: TestCoroutineScheduler,
) : BenchClock {
    override fun nanoTime(): Long = scheduler.currentTime * 1_000_000

    override fun unixMicros(at: Long): Long = 1_790_000_000_000_000 + at / 1000
}

private fun TestScope.clock() = VirtualClock(testScheduler)

private const val MS = 1_000_000L

private fun echo(
    request: EchoRequest,
    index: Int = 0,
): EchoResponse =
    EchoResponse
        .newBuilder()
        .setMessage(request.message)
        .setIndex(index)
        .build()

private fun unavailable() = TrevRpcException(Status(Code.UNAVAILABLE, "down"))

/** An operation that takes the time of each of [durations] in turn, failing where it is negative. */
private class Scripted(
    private val durations: List<Long>,
    private val messages: Int = 1,
) : Operation {
    var runs = 0
    var closed = false

    override suspend fun run(): Int {
        val duration = durations[minOf(runs++, durations.size - 1)]
        delay(kotlin.math.abs(duration))
        if (duration < 0) throw unavailable()
        return messages
    }

    override suspend fun close() {
        closed = true
    }
}

/** Echo calls that answer each request after [latency] milliseconds. */
private open class FakeEcho(
    private val latency: Long = 10,
) : EchoCalls {
    override suspend fun unary(request: EchoRequest): EchoResponse {
        delay(latency)
        return echo(request)
    }

    override fun serverStream(request: EchoRequest): Flow<EchoResponse> =
        flow {
            repeat(request.count) { index ->
                delay(latency)
                emit(echo(request, index))
            }
        }

    override suspend fun clientStream(requests: Flow<EchoRequest>): EchoResponse {
        val text = StringBuilder()
        var count = 0
        requests.collect {
            text.append(it.message)
            count++
        }
        delay(latency)
        return EchoResponse
            .newBuilder()
            .setMessage(text.toString())
            .setIndex(count)
            .build()
    }

    override fun bidi(requests: Flow<EchoRequest>): Flow<EchoResponse> =
        requests.map {
            delay(latency)
            echo(it)
        }
}

class BenchConfigTest {
    @Test
    fun parsesArgumentsAndDefaults() {
        val arguments = mapOf("scenario" to "paced", "transport" to "http2", "rate" to "25", "slow-us" to "68000")
        val config = BenchConfig.parse(arguments::get)

        assertEquals(BenchConfig(scenario = "paced", transport = "http2", rate = 25.0, slowMicros = 68_000), config)
        assertTrue(config.paced)
    }

    @Test
    fun rejectsInvalidArguments() {
        assertThrows<IllegalArgumentException> { BenchConfig.parse(mapOf("scenario" to "unary")::get) }
        assertThrows<IllegalArgumentException> {
            BenchConfig.parse(mapOf("scenario" to "unreliable-paced", "transport" to "http3")::get)
        }
        assertThrows<IllegalArgumentException> {
            BenchConfig.parse(mapOf("scenario" to "unary", "transport" to "http3", "size" to "big")::get)
        }
        assertThrows<IllegalArgumentException> {
            BenchConfig.parse(mapOf("scenario" to "unary", "transport" to "http3", "metadata-size" to "8193")::get)
        }
    }
}

class OperationLoopTest {
    @Test
    fun countsOnlyOperationsInsideTheWindow() =
        runTest {
            val clock = clock()
            // Operations of 30 ms from 0: those from 30 to 90 and 90 to 120 fit in [20, 120], the
            // ones that start at 0 and 120 do not.
            val window = Window(20 * MS, 120 * MS)
            val tally = Tally(window)
            val operation = Scripted(listOf(30), messages = 2)

            OperationLoop(operation, clock).work(tally, window)

            assertEquals(3, tally.latencies.size)
            assertEquals(listOf(30 * MS, 30 * MS, 30 * MS), tally.latencies.toLongArray().toList())
            assertEquals(6, tally.messages)
            assertEquals(4, operation.runs)
            assertTrue(operation.closed)
        }

    @Test
    fun countsFailuresInsideTheWindowAndGoesOn() =
        runTest {
            val clock = clock()
            val window = Window(0, 100 * MS)
            val tally = Tally(window)
            // Fails after 10 ms, waits ERROR_BACKOFF, then succeeds in 10 ms until the end.
            val operation = Scripted(listOf(-10, 10))

            OperationLoop(operation, clock).work(tally, window)

            assertEquals(1, tally.errors)
            assertEquals(8, tally.messages)
        }

    @Test
    fun rethrowsWhatIsNotAFailedOperation() =
        runTest {
            val window = Window(0, 100 * MS)
            val operation =
                object : Operation {
                    override suspend fun run(): Int = throw IllegalStateException("bug")
                }

            assertThrows<IllegalStateException> { OperationLoop(operation, clock()).work(Tally(window), window) }
        }

    @Test
    fun timelineCountsMessagesWhereTheirOperationCompleted() =
        runTest {
            val clock = clock()
            val window = Window(0, 100 * MS, timelineMillis = 40)
            val tally = Tally(window)

            OperationLoop(Scripted(listOf(30), messages = 1), clock).work(tally, window)

            // Completed at 30, 60, 90 and 120: the last after the window.
            assertEquals(3, window.buckets)
            assertEquals(listOf(1L, 1L, 1L), tally.timeline.toList())
        }
}

class MeasureTest {
    @Test
    fun summarizesTheWindow() =
        runTest {
            val clock = clock()
            val config =
                BenchConfig(
                    scenario = "unary",
                    transport = "http3",
                    size = 1024,
                    concurrency = 2,
                    durationSeconds = 0.1,
                    warmupSeconds = 0.05,
                    slowMicros = 15_000,
                    timelineMillis = 50,
                )
            val workloads =
                listOf(OperationLoop(Scripted(listOf(10)), clock), OperationLoop(Scripted(listOf(20)), clock))

            val measured = measure(config, workloads, clock)
            val json = summarize(config, measured, clock.unixMicros(measured.window.start))

            // In [50, 150] ms: ten 10 ms calls from 50, and four 20 ms calls from 60. The timeline
            // also counts the calls that completed at 50 and 60 but started before the window.
            assertEquals(
                """{"scenario":"unary","transport":"http3","size":1024,"metadata_size":0,""" +
                    """"metadata_scope":"call","concurrency":2,"connections":1,"duration_s":0.1,""" +
                    """"ops":14,"msgs":14,"errors":0,"ops_per_sec":140.0,"msgs_per_sec":140.0,""" +
                    """"bytes_per_sec":143360.0,"latency_us":{"p50":10000.0,"p90":20000.0,""" +
                    """"p99":20000.0,"p999":20000.0},"lost":0,"payload":"repeat","compression":"none",""" +
                    """"slow":4,"timeline":{"start_unix_us":1790000000050000,"bucket_ms":50,""" +
                    """"msgs":[7,8]}}""",
                json,
            )
        }

    @Test
    fun cancelsWorkersAfterTheGracePeriod() =
        runTest {
            val clock = clock()
            val config = BenchConfig(scenario = "unary", transport = "http3", durationSeconds = 0.1, warmupSeconds = 0.0)
            val stuck = Scripted(listOf(10, 60_000))

            val measured = measure(config, listOf(OperationLoop(stuck, clock)), clock)

            assertEquals(1, measured.tallies.single().messages)
            assertTrue(stuck.closed)
            assertEquals(100 + GRACE.inWholeMilliseconds, testScheduler.currentTime)
        }

    @Test
    fun failsWhenNoOperationCompleted() =
        runTest {
            val clock = clock()
            val config = BenchConfig(scenario = "unary", transport = "http3", durationSeconds = 0.01, warmupSeconds = 0.0)

            val measured = measure(config, listOf(OperationLoop(Scripted(listOf(-1)), clock)), clock)
            val error = assertThrows<BenchException> { summarize(config, measured, 0) }

            assertTrue(error.message!!.startsWith("no operation completed in the 0.01s measured window ("), error.message)
        }

    @Test
    fun percentilesAreNearestRank() {
        val sorted = LongArray(100) { (it + 1) * 1000L }

        assertEquals(50.0, percentileMicros(sorted, 0.5))
        assertEquals(99.0, percentileMicros(sorted, 0.99))
        assertEquals(100.0, percentileMicros(sorted, 0.999))
        assertEquals(1.0, percentileMicros(longArrayOf(1000), 0.5))
    }

    @Test
    fun jsonEscapesStrings() {
        assertEquals("""{"a":"q\"b\\\u000a","n":[1,2]}""", JsonObject().put("a", "q\"b\\\n").put("n", longArrayOf(1, 2)).toString())
    }
}

class ScenariosTest {
    @Test
    fun streamingOperationsCheckTheirResponses() =
        runTest {
            val clock = clock()
            val echo = FakeEcho()
            for (scenario in listOf("server-stream", "client-stream")) {
                val config = BenchConfig(scenario = scenario, transport = "http3", size = 8, messages = 3)
                val operation = (workloads(config, echo, this, clock).single() as OperationLoop)
                val window = Window(0, 20 * MS)
                val tally = Tally(window)
                operation.work(tally, window)
                assertEquals(0, tally.errors, scenario)
            }
            val short =
                object : FakeEcho() {
                    override fun serverStream(request: EchoRequest): Flow<EchoResponse> =
                        super.serverStream(request.toBuilder().setCount(request.count - 1).build())
                }
            val error =
                assertThrows<BenchException> {
                    ServerStreamOperation(short, "x", 3).run()
                }
            assertEquals("received 2 responses, want 3", error.message)
        }

    @Test
    fun bidiKeepsItsStreamAndOpensAnotherAfterAFailure() =
        runTest {
            var opened = 0
            var failNext = false
            val bidi = { requests: Flow<EchoRequest> ->
                opened++
                requests.map {
                    delay(5)
                    if (failNext) {
                        failNext = false
                        throw unavailable()
                    }
                    echo(it)
                }
            }
            coroutineScope {
                val operation = BidiOperation(bidi, "xyz", this)
                assertEquals(1, operation.run())
                assertEquals(1, operation.run())
                assertEquals(1, opened)
                failNext = true
                assertThrows<TrevRpcException> { operation.run() }
                assertEquals(1, operation.run())
                assertEquals(2, opened)
                operation.close()
            }
        }

    @Test
    fun pacedMessagesCarryTheirNumber() {
        assertEquals("12 xxxx", pacedMessage(12, "xxxxxxx"))
        assertEquals("123 ", pacedMessage(123, "xx"))
        assertEquals(12, pacedSequence("12 xxxx"))
        assertNull(pacedSequence("x12 xx"))
        assertNull(pacedSequence(" 12"))
    }
}

class PacedWorkloadTest {
    @Test
    fun countsEchoesInTimeAndLosesTheRest() =
        runTest {
            val clock = clock()
            // Every fourth echo takes 600 ms, past the deadline; the others 20 ms.
            val bidi = { requests: Flow<EchoRequest> ->
                channelFlow {
                    requests.collect {
                        launch {
                            val sequence = pacedSequence(it.message)!!
                            delay(if (sequence % 4 == 3) 600L else 20L)
                            send(echo(it))
                        }
                    }
                }
            }
            val window = Window(100 * MS, 300 * MS, timelineMillis = 100)
            val tally = Tally(window)

            // One message every 10 ms: those scheduled at 100 to 290 ms count.
            PacedWorkload(bidi, "x".repeat(16), 10 * MS, clock).work(tally, window)

            assertEquals(0, tally.errors)
            assertEquals(15, tally.messages)
            assertEquals(5, tally.lost)
            assertTrue(tally.latencies.toLongArray().all { it == 20 * MS })
            // Echoes that arrived in time at 100 to 190 ms, and at 200 to 290 ms.
            assertEquals(listOf(8L, 7L), tally.timeline.toList())
        }

    @Test
    fun aFailedStreamCountsAnErrorAndLosesWhatWasDue() =
        runTest {
            val clock = clock()
            var streams = 0
            val bidi = { requests: Flow<EchoRequest> ->
                val stream = ++streams
                flow {
                    requests.collect {
                        val sequence = pacedSequence(it.message)!!
                        if (stream == 1 && sequence == 5) throw unavailable()
                        emit(echo(it))
                    }
                }
            }
            val window = Window(0, 100 * MS)
            val tally = Tally(window)

            PacedWorkload(bidi, "x", 10 * MS, clock).work(tally, window)

            assertEquals(2, streams)
            assertEquals(1, tally.errors)
            // Message 5 failed with the stream, and the next stream starts with message 6.
            assertEquals(9, tally.messages)
            assertEquals(1, tally.lost)
        }

    @Test
    fun aStreamTheServerEndsEarlyCountsAnErrorAndOpensAnother() =
        runTest {
            val clock = clock()
            var streams = 0
            val bidi = { requests: Flow<EchoRequest> ->
                val stream = ++streams
                requests.takeWhile { stream > 1 || pacedSequence(it.message)!! < 6 }.map { echo(it) }
            }
            val window = Window(0, 100 * MS)
            val tally = Tally(window)

            PacedWorkload(bidi, "x", 10 * MS, clock).work(tally, window)

            // The first stream ends when message 6 reaches it. The sender finds out at 70 ms, when
            // message 7 is due, and the next stream starts with message 8, at 80 ms.
            assertEquals(2, streams)
            assertEquals(1, tally.errors)
            assertEquals(8, tally.messages)
            assertEquals(2, tally.lost)
        }
}
