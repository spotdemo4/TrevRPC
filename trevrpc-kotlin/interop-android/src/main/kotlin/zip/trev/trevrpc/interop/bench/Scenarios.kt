package zip.trev.trevrpc.interop.bench

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.consumeAsFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.yield
import trevrpc.interop.v1.EchoClient
import trevrpc.interop.v1.Interop.EchoRequest
import trevrpc.interop.v1.Interop.EchoResponse
import trevrpc.interop.v1.ValidationBenchClient
import trevrpc.interop.v1.ValidationBenchOuterClass.BenchRequest
import trevrpc.interop.v1.ValidationBenchOuterClass.CelBenchRequest
import trevrpc.interop.v1.ValidationBenchOuterClass.StandardBenchRequest
import java.util.concurrent.atomic.AtomicLongArray
import kotlin.math.roundToLong
import kotlin.time.Duration.Companion.milliseconds

/** How long after its send a paced message's echo may arrive and still count as delivered. */
val PACED_DEADLINE = 500.milliseconds

/**
 * The calls of the `Echo` service the scenarios make, as the generated `EchoClient` makes them, with
 * the options of every call applied.
 */
interface EchoCalls {
    suspend fun unary(request: EchoRequest): EchoResponse

    fun serverStream(request: EchoRequest): Flow<EchoResponse>

    suspend fun clientStream(requests: Flow<EchoRequest>): EchoResponse

    fun bidi(requests: Flow<EchoRequest>): Flow<EchoResponse>
}

/** The calls of a generated client, as an app makes them. */
fun EchoClient.calls(): EchoCalls {
    val client = this
    return object : EchoCalls {
        override suspend fun unary(request: EchoRequest) = client.unary(request)

        override fun serverStream(request: EchoRequest) = client.serverStream(request)

        override suspend fun clientStream(requests: Flow<EchoRequest>) = client.clientStream(requests)

        override fun bidi(requests: Flow<EchoRequest>) = client.bidi(requests)
    }
}

/**
 * The `ValidationBench` calls of one rule set: its unary and client-streaming methods, as the
 * generated `ValidationBenchClient` makes them, and the request they send.
 */
class ValidationCalls<Req : Any>(
    val request: Req,
    val unary: suspend (Req) -> EchoResponse,
    val clientStream: suspend (Flow<Req>) -> EchoResponse,
) {
    /** The operation of the validation scenario [scenario], whose payload is [message]. */
    fun operation(
        scenario: String,
        message: String,
        count: Int,
    ): Operation =
        when (scenario) {
            "validation-unary" -> UnaryOperation(unary, request, message)
            "validation-client-stream" -> ClientStreamOperation(clientStream, request, message, count)
            else -> throw IllegalArgumentException("$scenario is not a validation scenario")
        }
}

/**
 * The calls of the rule set [validation] (see [BENCH_VALIDATIONS]), sending the validation
 * scenarios' request around [message]. Each rule set's request type has `BenchRequest`'s encoding,
 * so every rule set sends the same bytes, as the other clients do; the request has the rule set's
 * own type, as an app's would, so that a channel that checks requests checks it against its rules.
 */
fun ValidationBenchClient.calls(
    validation: String,
    message: String,
): ValidationCalls<*> {
    val client = this
    val request = benchRequest(message)
    return when (validation) {
        "none" -> {
            ValidationCalls(request, { client.unary(it) }, { client.clientStream(it) })
        }

        "standard" -> {
            ValidationCalls(
                StandardBenchRequest.parseFrom(request.toByteArray()),
                { client.standardUnary(it) },
                { client.standardClientStream(it) },
            )
        }

        "cel" -> {
            ValidationCalls(CelBenchRequest.parseFrom(request.toByteArray()), { client.celUnary(it) }, { client.celClientStream(it) })
        }

        else -> {
            throw IllegalArgumentException("unknown validation $validation")
        }
    }
}

/**
 * The validation scenarios' request: values that keep every rule of `StandardBenchRequest` and
 * `CelBenchRequest`, as the other clients send, around [message].
 */
fun benchRequest(message: String): BenchRequest =
    BenchRequest
        .newBuilder()
        .setRequestId("0b6e8f3c-2d4a-4e7b-9c1f-5a8d7e6b3c20")
        .setEmail("alice@example.com")
        .setRegion("eu-west-1")
        .setQuantity(3)
        .addAllTags(listOf("checkout", "mobile", "beta"))
        .setStartMs(1_790_000_000_000)
        .setEndMs(1_790_000_060_000)
        .setMessage(message)
        .build()

/**
 * One workload per worker for [config]'s scenario. The payload is `size` times the letter x, the
 * same in every request. A bidi, paced or burst-stream worker keeps its stream open across
 * operations, under [scope]. The validation scenarios call what [validation] returns for the
 * payload.
 */
fun workloads(
    config: BenchConfig,
    echo: EchoCalls,
    scope: CoroutineScope,
    clock: BenchClock,
    validation: ((String) -> ValidationCalls<*>)? = null,
): List<Workload> {
    val message = "x".repeat(config.size)
    return List(config.concurrency) {
        when {
            config.paced -> PacedWorkload(echo::bidi, message, (1e9 / config.rate).roundToLong(), clock)
            config.burst -> BurstWorkload(echo::bidi, message, config.messages, (config.pauseSeconds * 1e9).roundToLong(), scope, clock)
            else -> OperationLoop(operation(config, echo, message, scope, validation), clock)
        }
    }
}

private fun operation(
    config: BenchConfig,
    echo: EchoCalls,
    message: String,
    scope: CoroutineScope,
    validation: ((String) -> ValidationCalls<*>)?,
): Operation =
    when (config.scenario) {
        "unary" -> {
            UnaryOperation(echo::unary, echoRequest(message), message)
        }

        "server-stream" -> {
            ServerStreamOperation(echo, message, config.messages)
        }

        "client-stream" -> {
            ClientStreamOperation(echo::clientStream, echoRequest(message), message, config.messages)
        }

        "bidi" -> {
            BidiOperation(echo::bidi, message, scope)
        }

        in VALIDATION_SCENARIOS -> {
            requireNotNull(validation) { "${config.scenario} needs the ValidationBench calls" }(message)
                .operation(config.scenario, message, config.messages)
        }

        else -> {
            throw IllegalArgumentException("no operation for ${config.scenario}")
        }
    }

/** `EchoRequest {message, count}`. */
fun echoRequest(
    message: String,
    count: Int = 0,
): EchoRequest =
    EchoRequest
        .newBuilder()
        .setMessage(message)
        .setCount(count)
        .build()

private fun expectLength(
    response: EchoResponse,
    message: String,
) {
    if (response.message.length != message.length) {
        throw BenchException("response has ${response.message.length} bytes, want ${message.length}")
    }
}

/** A unary call sending [request], whose payload is [message], such as `Unary {message}`. */
class UnaryOperation<Req>(
    private val unary: suspend (Req) -> EchoResponse,
    private val request: Req,
    private val message: String,
) : Operation {
    override suspend fun run(moments: Moments): Int {
        expectLength(unary(request), message)
        return 1
    }
}

/** `ServerStream {message, count}`, reading every response, each of which moves when it arrives. */
class ServerStreamOperation(
    private val echo: EchoCalls,
    private val message: String,
    private val count: Int,
) : Operation {
    private val request = echoRequest(message, count)

    override suspend fun run(moments: Moments): Int {
        var received = 0
        echo.serverStream(request).collect { response ->
            expectLength(response, message)
            received++
            moments.moved()
        }
        if (received != count) throw BenchException("received $received responses, want $count")
        return received
    }
}

/**
 * A client-streaming call, such as `ClientStream`, sending [request], whose payload is [message],
 * [count] times, each of which moves when the call has taken it, then reading the response.
 */
class ClientStreamOperation<Req>(
    private val clientStream: suspend (Flow<Req>) -> EchoResponse,
    private val request: Req,
    private val message: String,
    private val count: Int,
) : Operation {
    override suspend fun run(moments: Moments): Int {
        val requests =
            flow {
                repeat(count) {
                    emit(request)
                    moments.moved()
                }
            }
        val response = clientStream(requests)
        val bytes = count.toLong() * message.length
        if (response.index != count || response.message.length.toLong() != bytes) {
            throw BenchException(
                "response covers ${response.index} messages and ${response.message.length} bytes, want $count and $bytes",
            )
        }
        return count
    }
}

/**
 * A `Bidi` call kept open across operations: its requests go into [requests], and its responses,
 * or how it ended, come out of [responses]. It runs under [scope] but never fails it.
 */
private class OpenBidi(
    scope: CoroutineScope,
    bidi: (Flow<EchoRequest>) -> Flow<EchoResponse>,
) {
    val requests = Channel<EchoRequest>(Channel.UNLIMITED)
    val responses = Channel<EchoResponse>(Channel.UNLIMITED)
    private val job: Job =
        scope.launch {
            try {
                bidi(requests.consumeAsFlow()).collect { responses.send(it) }
                responses.close()
            } catch (error: Exception) {
                responses.close(error)
            }
        }

    /** The next response; throws how the call failed, or [BenchException] if it ended. */
    suspend fun receive(): EchoResponse {
        val result = responses.receiveCatching()
        result.exceptionOrNull()?.let { throw it }
        return result.getOrNull() ?: throw BenchException("the stream ended before the echo")
    }

    suspend fun close() {
        requests.close()
        job.cancelAndJoin()
    }
}

/** One round trip on a `Bidi` stream that the worker keeps open, opened again after a failure. */
class BidiOperation(
    private val bidi: (Flow<EchoRequest>) -> Flow<EchoResponse>,
    private val message: String,
    private val scope: CoroutineScope,
) : Operation {
    private val request = echoRequest(message)
    private var call: OpenBidi? = null

    override suspend fun run(moments: Moments): Int {
        val open = call ?: OpenBidi(scope, bidi).also { call = it }
        try {
            open.requests.send(request)
            expectLength(open.receive(), message)
        } catch (error: Throwable) {
            withContext(NonCancellable) { close() }
            throw error
        }
        return 1
    }

    override suspend fun close() {
        val open = call ?: return
        call = null
        open.close()
    }
}

/**
 * Keeps one `Bidi` stream open and asks for a burst of [count] echoes with one request,
 * `{message, count}`, reads them, then leaves the stream idle for [pauseNanos] before the next
 * request, as a watch or a feed that delivers a batch of changes after a quiet spell does. Each
 * burst is one operation, from its request to its last echo, counted when it finishes inside the
 * window; its echoes count in `msgs` when they arrive there, and each has a latency from the
 * request to its arrival. Only the time in bursts counts towards `msgs_per_sec`: the part of each
 * successful burst inside the window adds to the worker's busy time. A failed burst counts one
 * error when it finished inside the window, and the worker opens a new stream.
 */
class BurstWorkload(
    private val bidi: (Flow<EchoRequest>) -> Flow<EchoResponse>,
    private val message: String,
    private val count: Int,
    private val pauseNanos: Long,
    private val scope: CoroutineScope,
    private val clock: BenchClock,
) : Workload {
    private val request = echoRequest(message, count)

    override suspend fun work(
        tally: Tally,
        window: Window,
    ) {
        val moments = Moments(clock)
        var call: OpenBidi? = null
        // The requests sent on the current stream, which number the index of their echoes.
        var sent = 0
        try {
            var first = true
            while (true) {
                // A pause that would outlast the window ends with it.
                if (!first) clock.sleepUntil(minOf(clock.nanoTime() + pauseNanos, window.end))
                first = false
                // A new stream's call starts in its own coroutine: let it start before the burst
                // begins, so the burst is timed from its request, as in the other runtimes.
                val open =
                    call ?: OpenBidi(scope, bidi).also {
                        call = it
                        yield()
                    }
                val began = clock.nanoTime()
                if (began >= window.end) return
                moments.times.clear()
                try {
                    burst(open, sent, moments)
                } catch (error: Exception) {
                    if (!isOperationFailure(error)) throw error
                    withContext(NonCancellable) { open.close() }
                    call = null
                    sent = 0
                    if (window.contains(clock.nanoTime())) tally.errors++
                    delay(ERROR_BACKOFF)
                    continue
                }
                sent++
                val finished = clock.nanoTime()
                tally.moved(moments.times)
                tally.busy += window.overlap(began, finished)
                if (window.contains(finished)) {
                    tally.bursts++
                    for (index in 0 until moments.times.size) tally.latencies.add(moments.times[index] - began)
                }
            }
        } finally {
            withContext(NonCancellable) { call?.close() }
        }
    }

    /** Sends the request of burst number [index] on [open] and reads its echoes, noting when each arrived. */
    private suspend fun burst(
        open: OpenBidi,
        index: Int,
        moments: Moments,
    ) {
        open.requests.send(request)
        repeat(count) {
            val response = open.receive()
            if (response.message.length != message.length || response.index != index) {
                throw BenchException(
                    "echo of request ${response.index} has ${response.message.length} bytes, " +
                        "want request $index and ${message.length} bytes",
                )
            }
            moments.moved()
        }
    }
}

/** The number in decimal and a space in place of the start of the payload, as bench/README.md says. */
fun pacedMessage(
    sequence: Int,
    payload: String,
): String {
    val prefix = "$sequence "
    return if (payload.length <= prefix.length) prefix else prefix + payload.substring(prefix.length)
}

/** The number a paced message starts with, or null if it starts with none. */
fun pacedSequence(message: String): Int? {
    val space = message.indexOf(' ')
    if (space <= 0) return null
    val digits = message.substring(0, space)
    return if (digits.all { it in '0'..'9' }) digits.toIntOrNull() else null
}

/**
 * Keeps one `Bidi` stream open and sends a request asking for one echo every [intervalNanos], on
 * schedule from the start of the warmup until [PACED_DEADLINE] after the end of the window,
 * reading the echoes as they arrive. Each message scheduled inside the window is one operation:
 * delivered, with the time from its send to its echo, if the echo arrives within [PACED_DEADLINE]
 * of the send, and lost otherwise. A stream that fails, or that the server ends before the last
 * message is sent, counts one error and is opened again; the messages whose time passed in between
 * are lost, not sent late.
 *
 * The sender is the call's request flow, so it sends the next message only once the call has taken
 * the last one, as Go's blocking `Send` does: a sender behind its schedule sends its overdue
 * messages as fast as the stream takes them, instead of queueing them all in memory.
 */
class PacedWorkload(
    private val bidi: (Flow<EchoRequest>) -> Flow<EchoResponse>,
    private val payload: String,
    private val intervalNanos: Long,
    private val clock: BenchClock,
) : Workload {
    private val deadline = PACED_DEADLINE.inWholeNanoseconds

    override suspend fun work(
        tally: Tally,
        window: Window,
    ) {
        val base = clock.nanoTime()
        val run = PacedRun(base, ((window.end + deadline - base) / intervalNanos).toInt() + 1)
        try {
            while (run.next < run.total) {
                try {
                    stream(tally, run)
                    break
                } catch (error: Exception) {
                    if (!isOperationFailure(error)) throw error
                    if (window.contains(clock.nanoTime())) tally.errors++
                    delay(ERROR_BACKOFF)
                    run.next = maxOf(run.next, ((clock.nanoTime() - base) / intervalNanos).toInt() + 1)
                }
            }
        } finally {
            // Also when the run cancels a stream that outlives the grace period: the echoes that
            // came back in time still count, and the rest are lost.
            for (index in 0 until run.total) {
                val scheduled = base + index * intervalNanos
                if (scheduled < window.start || scheduled >= window.end) continue
                val rtt = run.rtts[index]
                if (rtt in 0..deadline) {
                    tally.latencies.add(rtt)
                    tally.messages++
                } else {
                    tally.lost++
                }
            }
        }
    }

    /** The messages of one worker: when each was sent, and how long its echo took, or [UNSET]. */
    private class PacedRun(
        val base: Long,
        val total: Int,
    ) {
        val sent = AtomicLongArray(total).apply { for (index in 0 until total) set(index, UNSET) }
        val rtts = AtomicLongArray(total).apply { for (index in 0 until total) set(index, UNSET) }

        /** The next message to send. */
        @Volatile
        var next = 0
    }

    private suspend fun stream(
        tally: Tally,
        run: PacedRun,
    ) {
        val requests =
            flow {
                while (run.next < run.total) {
                    clock.sleepUntil(run.base + run.next * intervalNanos)
                    val request = echoRequest(pacedMessage(run.next, payload), count = 1)
                    run.sent[run.next] = clock.nanoTime()
                    run.next++
                    // Suspends until the call has taken the request.
                    emit(request)
                }
            }
        bidi(requests).collect { response ->
            val arrived = clock.nanoTime()
            val sequence = pacedSequence(response.message)
            if (sequence == null || sequence >= run.total) {
                throw BenchException("echo \"${response.message.take(20)}\" carries no number")
            }
            val sentAt = run.sent[sequence]
            if (sentAt == UNSET) throw BenchException("echo of message $sequence, which was not sent")
            if (run.rtts[sequence] == UNSET) {
                val rtt = arrived - sentAt
                run.rtts[sequence] = rtt
                if (rtt <= deadline) tally.delivered(arrived, 1)
            }
        }
        if (run.next < run.total) throw BenchException("the stream ended before message ${run.next} was sent")
    }

    private companion object {
        const val UNSET = Long.MIN_VALUE
    }
}
