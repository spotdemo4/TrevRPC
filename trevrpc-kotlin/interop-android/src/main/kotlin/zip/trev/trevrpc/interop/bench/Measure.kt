package zip.trev.trevrpc.interop.bench

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import zip.trev.trevrpc.TrevRpcException
import kotlin.math.ceil
import kotlin.math.roundToLong
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.nanoseconds
import kotlin.time.Duration.Companion.seconds

/** How long operations still running when the window ends get to finish before they are cancelled. */
val GRACE = 10.seconds

/** How long a worker pauses after a failed operation, so that a dead connection is not a busy loop. */
val ERROR_BACKOFF = 1.milliseconds

/** A check of a response that failed, which counts as a failed operation, as a failed call does. */
class BenchException(
    message: String,
) : Exception(message)

/** Whether [error], thrown by an operation, is a failed operation rather than a bug in the benchmark. */
fun isOperationFailure(error: Throwable): Boolean =
    error !is CancellationException && (error is TrevRpcException || error is BenchException)

/** Where the benchmark reads the time and waits: the monotonic clock, or a test's virtual one. */
interface BenchClock {
    /** Nanoseconds from an arbitrary origin. */
    fun nanoTime(): Long

    /** Suspends until [nanoTime] reaches [deadline]. */
    suspend fun sleepUntil(deadline: Long) {
        val remaining = deadline - nanoTime()
        if (remaining > 0) delay(remaining.nanoseconds)
    }

    /** The wall clock at [nanoTime] [at], in microseconds since the Unix epoch. */
    fun unixMicros(at: Long): Long
}

object SystemBenchClock : BenchClock {
    override fun nanoTime(): Long = System.nanoTime()

    override fun unixMicros(at: Long): Long = System.currentTimeMillis() * 1000 + (at - System.nanoTime()) / 1000
}

/**
 * The measured window, [start] to [end] by [BenchClock.nanoTime], cut into the intervals of a
 * timeline when [timelineMillis] is positive.
 */
class Window(
    val start: Long,
    val end: Long,
    timelineMillis: Int = 0,
) {
    private val bucketNanos = timelineMillis * 1_000_000L

    /** How many intervals the timeline has: `ceil(duration / interval)`, none without one. */
    val buckets: Int = if (bucketNanos > 0) ((end - start + bucketNanos - 1) / bucketNanos).toInt() else 0

    /**
     * Whether [at] is inside the window, [start] inclusive and [end] exclusive: an operation counts
     * when it finishes inside, whenever it started, and a message when it moves inside.
     */
    fun contains(at: Long): Boolean = at >= start && at < end

    /** How much of [from] to [to] lies inside the window, in nanoseconds. */
    fun overlap(
        from: Long,
        to: Long,
    ): Long = (minOf(to, end) - maxOf(from, start)).coerceAtLeast(0)

    /** The timeline interval [at] falls in, or -1 outside the window or without a timeline. */
    fun bucket(at: Long): Int {
        if (bucketNanos <= 0 || at < start) return -1
        val index = (at - start) / bucketNanos
        return if (index < buckets) index.toInt() else -1
    }
}

/** A growable array of nanosecond times, without boxing each one. */
class Samples {
    private var values = LongArray(1024)
    var size = 0
        private set

    fun add(value: Long) {
        if (size == values.size) values = values.copyOf(size * 2)
        values[size++] = value
    }

    operator fun get(index: Int): Long = values[index]

    fun clear() {
        size = 0
    }

    fun toLongArray(): LongArray = values.copyOf(size)
}

/**
 * When each message of a worker's running operation moved: a stream's response when it was
 * received, a request when its send returned. An operation that carries one message notes none,
 * and its messages move when it finishes. A worker reuses one across its operations.
 */
class Moments(
    private val clock: BenchClock,
) {
    val times = Samples()

    fun moved() {
        times.add(clock.nanoTime())
    }
}

/**
 * What one worker measured. Each worker has its own, so workers share nothing while they run;
 * [summarize] adds them up.
 */
class Tally(
    private val window: Window,
) {
    /**
     * The latency of every operation that finished inside the window, or of every paced message
     * scheduled there and delivered in time, in nanoseconds.
     */
    val latencies = Samples()
    var messages = 0L
    var errors = 0L
    var lost = 0L

    /** The bursts of burst-stream that finished inside the window, whose latencies are one per echo. */
    var bursts = 0L

    /** The nanoseconds the successful bursts of burst-stream spent inside the window. */
    var busy = 0L

    /** The messages delivered in each interval of the window, with a timeline. */
    val timeline = LongArray(window.buckets)

    /**
     * Counts [messages] delivered at [at] in the timeline: when they moved, or when a paced echo
     * arrived in time.
     */
    fun delivered(
        at: Long,
        messages: Int,
    ) {
        val bucket = window.bucket(at)
        if (bucket >= 0) timeline[bucket] += messages.toLong()
    }

    /** Counts [messages] that moved at [at], in [messages] and the timeline, if inside the window. */
    fun moved(
        at: Long,
        messages: Int,
    ) {
        if (!window.contains(at)) return
        this.messages += messages
        delivered(at, messages)
    }

    /** Counts a message that moved at each of [times], those inside the window. */
    fun moved(times: Samples) {
        for (index in 0 until times.size) moved(times[index], 1)
    }
}

/** One operation of a scenario, which a worker runs back to back. */
interface Operation {
    /**
     * Performs one operation and returns the messages it carried, noting in [moments] when each
     * moved if it carried them one by one.
     */
    suspend fun run(moments: Moments): Int

    /** Releases what the operation holds across runs, such as an open stream. */
    suspend fun close() {}
}

/** What one worker does for the whole run. */
fun interface Workload {
    suspend fun work(
        tally: Tally,
        window: Window,
    )
}

/**
 * Runs [operation] back to back until the end of the window. An operation counts when it finishes
 * inside the window, whenever it started; the messages of one that succeeds count when they moved
 * inside it, whenever it finished. A failed operation counts as an error when it finished inside,
 * and the worker goes on after [ERROR_BACKOFF].
 */
class OperationLoop(
    private val operation: Operation,
    private val clock: BenchClock,
) : Workload {
    override suspend fun work(
        tally: Tally,
        window: Window,
    ) {
        val moments = Moments(clock)
        val times = moments.times
        try {
            while (true) {
                val began = clock.nanoTime()
                if (began >= window.end) return
                times.clear()
                val messages =
                    try {
                        operation.run(moments)
                    } catch (error: Exception) {
                        if (!isOperationFailure(error)) throw error
                        if (window.contains(clock.nanoTime())) tally.errors++
                        delay(ERROR_BACKOFF)
                        continue
                    }
                val finished = clock.nanoTime()
                if (window.contains(finished)) tally.latencies.add(finished - began)
                if (times.size == 0) {
                    tally.moved(finished, messages)
                } else {
                    tally.moved(times)
                }
            }
        } finally {
            withContext(NonCancellable) { operation.close() }
        }
    }
}

/** The window and what every worker measured in it. */
class Measured(
    val window: Window,
    val tallies: List<Tally>,
)

/**
 * Runs one worker per workload for [BenchConfig.warmupSeconds], then for the measured window of
 * [BenchConfig.durationSeconds]. Workers still running [GRACE] after the window are cancelled.
 * An exception other than a failed operation fails the run.
 */
suspend fun measure(
    config: BenchConfig,
    workloads: List<Workload>,
    clock: BenchClock,
): Measured =
    coroutineScope {
        val start = clock.nanoTime() + (config.warmupSeconds * 1e9).roundToLong()
        val window = Window(start, start + (config.durationSeconds * 1e9).roundToLong(), config.timelineMillis)
        val tallies = workloads.map { Tally(window) }
        val workers = workloads.mapIndexed { index, workload -> launch { workload.work(tallies[index], window) } }
        val graceEnd = window.end + GRACE.inWholeNanoseconds
        if (withTimeoutOrNull((graceEnd - clock.nanoTime()).coerceAtLeast(0).nanoseconds) { workers.joinAll() } == null) {
            workers.forEach { it.cancel() }
            workers.joinAll()
        }
        Measured(window, tallies)
    }

/** The nearest-rank percentile [p] of sorted nanosecond latencies, in microseconds. */
fun percentileMicros(
    sorted: LongArray,
    p: Double,
): Double {
    val rank = maxOf(ceil(p * sorted.size).toInt(), 1)
    return sorted[rank - 1] / 1000.0
}

/**
 * The result line of the client contract (bench/README.md) for what [measured] holds, with the
 * timeline's start at [startUnixMicros] by the wall clock. Throws [BenchException] when no
 * operation finished inside the window and no message moved there. Without an operation that
 * finished inside, `ops` is 0 and the line has no `latency_us`.
 */
fun summarize(
    config: BenchConfig,
    measured: Measured,
    startUnixMicros: Long,
): String {
    val tallies = measured.tallies
    val latencies = LongArray(tallies.sumOf { it.latencies.size })
    var offset = 0
    for (tally in tallies) {
        val values = tally.latencies.toLongArray()
        values.copyInto(latencies, offset)
        offset += values.size
    }
    latencies.sort()
    val errors = tallies.sumOf { it.errors }
    val messages = tallies.sumOf { it.messages }
    if (latencies.isEmpty() && messages == 0L) {
        throw BenchException("no operation completed in the ${config.durationSeconds}s measured window ($errors failed)")
    }
    val seconds = config.durationSeconds
    // A burst's latencies are its echoes', and only the time in bursts counts towards its messages
    // per second: the messages over each worker's mean busy time, a worker's rate within its
    // bursts times the workers.
    val busySeconds = tallies.sumOf { it.busy } / 1e9
    val ops = if (config.burst) tallies.sumOf { it.bursts } else latencies.size.toLong()
    val messagesPerSecond =
        when {
            !config.burst -> messages / seconds
            busySeconds > 0 -> messages / (busySeconds / config.concurrency)
            else -> 0.0
        }
    val json =
        JsonObject()
            .put("scenario", config.scenario)
            .put("transport", config.transport)
            .put("size", config.size)
            .put("metadata_size", config.metadataSize)
            .put("metadata_scope", config.metadataScope)
            .put("concurrency", config.concurrency)
            .put("connections", 1)
            .put("duration_s", seconds)
            .put("ops", ops)
            .put("msgs", messages)
            .put("errors", errors)
            .put("ops_per_sec", ops / seconds)
            .put("msgs_per_sec", messagesPerSecond)
            .put("bytes_per_sec", messagesPerSecond * config.size)
    if (latencies.isNotEmpty()) {
        json.put(
            "latency_us",
            JsonObject()
                .put("p50", percentileMicros(latencies, 0.50))
                .put("p90", percentileMicros(latencies, 0.90))
                .put("p99", percentileMicros(latencies, 0.99))
                .put("p999", percentileMicros(latencies, 0.999)),
        )
    }
    json
        .put("lost", tallies.sumOf { it.lost })
        .put("payload", "repeat")
        .put("compression", "none")
    if (config.paced) json.put("rate", config.rate)
    if (config.burst) json.put("pause_s", config.pauseSeconds).put("busy_s", busySeconds)
    if (config.validated) json.put("validation", config.validation).put("client_validation", if (config.clientValidation) "on" else "off")
    if (config.slowMicros > 0) {
        val threshold = config.slowMicros * 1000
        json.put("slow", latencies.size - latencies.upperBound(threshold))
    }
    if (config.timelineMillis > 0) {
        val timeline = LongArray(measured.window.buckets)
        for (tally in tallies) tally.timeline.forEachIndexed { index, count -> timeline[index] += count }
        json.put(
            "timeline",
            JsonObject()
                .put("start_unix_us", startUnixMicros)
                .put("bucket_ms", config.timelineMillis)
                .put("msgs", timeline),
        )
    }
    return json.toString()
}

/** The index of the first value above [value] in a sorted array. */
private fun LongArray.upperBound(value: Long): Int {
    var low = 0
    var high = size
    while (low < high) {
        val middle = (low + high) ushr 1
        if (this[middle] <= value) low = middle + 1 else high = middle
    }
    return low
}

/**
 * A JSON object written in the order its fields are put. android.jar's org.json would do, but its
 * classes are stubs in host unit tests.
 */
class JsonObject {
    private val fields = StringBuilder()

    fun put(
        name: String,
        value: Any,
    ): JsonObject {
        if (fields.isNotEmpty()) fields.append(',')
        string(name)
        fields.append(':')
        when (value) {
            is String -> {
                string(value)
            }

            is Int, is Long -> {
                fields.append(value)
            }

            is Double -> {
                require(value.isFinite()) { "$name is not a finite number: $value" }
                fields.append(value)
            }

            is LongArray -> {
                value.joinTo(fields, ",", "[", "]")
            }

            is JsonObject -> {
                fields.append(value)
            }

            else -> {
                throw IllegalArgumentException("$name has an unsupported type: ${value::class}")
            }
        }
        return this
    }

    private fun string(value: String) {
        fields.append('"')
        for (char in value) {
            when {
                char == '"' || char == '\\' -> fields.append('\\').append(char)
                char < ' ' -> fields.append("\\u%04x".format(char.code))
                else -> fields.append(char)
            }
        }
        fields.append('"')
    }

    override fun toString(): String = "{$fields}"
}
