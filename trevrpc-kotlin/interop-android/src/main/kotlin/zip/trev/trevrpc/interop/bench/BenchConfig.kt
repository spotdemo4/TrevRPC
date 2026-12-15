package zip.trev.trevrpc.interop.bench

/** The scenarios the Android client runs; see bench/README.md. */
val BENCH_SCENARIOS =
    listOf("unary", "server-stream", "client-stream", "bidi", "paced", "burst-stream", "validation-unary", "validation-client-stream")

/** The scenarios that call `ValidationBench`, on the methods of the rule set of `validation`. */
val VALIDATION_SCENARIOS = listOf("validation-unary", "validation-client-stream")

/** The rule sets of the validation scenarios: no rules, standard rules, and standard and CEL rules. */
val BENCH_VALIDATIONS = listOf("none", "standard", "cel")

/** The transports, as the result's `transport` names them: Cronet over HTTP/3, or HTTP/2 with QUIC off. */
val BENCH_TRANSPORTS = listOf("http3", "http2")

/**
 * One benchmark cell, from the instrumentation arguments the host's `trevrpc-bench-android` passes
 * (`am instrument -e NAME VALUE`), named as the client contract's flags are without their dashes:
 * `scenario`, `transport`, `size`, `concurrency`, `messages`, `rate`, `pause`, `duration`, `warmup`,
 * `metadata-size`, `metadata-scope`, `slow-us`, `timeline-ms`, `validation` and `client-validation`
 * (`on` or `off`).
 */
data class BenchConfig(
    val scenario: String,
    val transport: String,
    val size: Int = 64,
    val concurrency: Int = 1,
    val messages: Int = 100,
    /** Messages per second each paced worker sends. */
    val rate: Double = 100.0,
    /** Seconds each burst-stream worker leaves its stream idle between bursts. */
    val pauseSeconds: Double = 1.0,
    val durationSeconds: Double = 5.0,
    val warmupSeconds: Double = 1.0,
    val metadataSize: Int = 0,
    /** Where the `bench-pad` entry goes: `call` or `connection`. */
    val metadataScope: String = "call",
    /** With a positive value, the result counts the operations that took longer. */
    val slowMicros: Long = 0,
    /** With a positive value, the result has a timeline of intervals this long. */
    val timelineMillis: Int = 0,
    /** The rule set of the validation scenarios' requests: `none`, `standard` or `cel`. */
    val validation: String = "none",
    /** Whether the validation scenarios check each request against its rules before sending it. */
    val clientValidation: Boolean = false,
) {
    init {
        require(scenario in BENCH_SCENARIOS) { "scenario must be one of ${BENCH_SCENARIOS.joinToString()}, not $scenario" }
        require(transport in BENCH_TRANSPORTS) { "transport must be one of ${BENCH_TRANSPORTS.joinToString()}, not $transport" }
        require(size >= 0) { "size must not be negative" }
        require(concurrency >= 1) { "concurrency must be at least 1" }
        require(messages >= 1) { "messages must be at least 1" }
        require(rate > 0 && rate.isFinite()) { "rate must be positive" }
        require(pauseSeconds in 0.0..MAX_PAUSE_SECONDS) { "pause must be between 0 and $MAX_PAUSE_SECONDS" }
        require(durationSeconds > 0 && durationSeconds.isFinite()) { "duration must be positive" }
        require(warmupSeconds >= 0 && warmupSeconds.isFinite()) { "warmup must not be negative" }
        require(metadataSize in 0..MAX_METADATA_SIZE) { "metadata-size must be between 0 and $MAX_METADATA_SIZE" }
        require(metadataScope in listOf("call", "connection")) { "metadata-scope must be call or connection" }
        require(slowMicros >= 0) { "slow-us must not be negative" }
        require(timelineMillis >= 0) { "timeline-ms must not be negative" }
        require(validation in BENCH_VALIDATIONS) { "validation must be one of ${BENCH_VALIDATIONS.joinToString()}, not $validation" }
        require(validated || validation == "none") { "validation applies to the validation scenarios only" }
        require(validated || !clientValidation) { "client-validation applies to the validation scenarios only" }
    }

    val paced: Boolean
        get() = scenario == "paced"

    val burst: Boolean
        get() = scenario == "burst-stream"

    /** Whether the scenario calls `ValidationBench`. */
    val validated: Boolean
        get() = scenario in VALIDATION_SCENARIOS

    companion object {
        /** `on` or `off` as a Boolean, or null for anything else. */
        private fun onOff(text: String): Boolean? =
            when (text) {
                "on" -> true
                "off" -> false
                else -> null
            }

        /** The largest metadata value TrevRPC allows, the most `metadata-size` may be. */
        const val MAX_METADATA_SIZE = 8 * 1024

        /** The longest `pause`: a day, far longer than any window, so its nanoseconds stay well inside a Long. */
        const val MAX_PAUSE_SECONDS = 86_400.0

        /** The cell the arguments describe; [argument] returns an argument's value, or null for its default. */
        fun parse(argument: (String) -> String?): BenchConfig {
            fun <T : Any> value(
                name: String,
                parse: (String) -> T?,
            ): T? = argument(name)?.let { text -> requireNotNull(parse(text)) { "invalid $name: $text" } }
            val defaults = BenchConfig(scenario = "unary", transport = "http3")
            return BenchConfig(
                scenario = requireNotNull(argument("scenario")) { "the scenario argument is required" },
                transport = requireNotNull(argument("transport")) { "the transport argument is required" },
                size = value("size", String::toIntOrNull) ?: defaults.size,
                concurrency = value("concurrency", String::toIntOrNull) ?: defaults.concurrency,
                messages = value("messages", String::toIntOrNull) ?: defaults.messages,
                rate = value("rate", String::toDoubleOrNull) ?: defaults.rate,
                pauseSeconds = value("pause", String::toDoubleOrNull) ?: defaults.pauseSeconds,
                durationSeconds = value("duration", String::toDoubleOrNull) ?: defaults.durationSeconds,
                warmupSeconds = value("warmup", String::toDoubleOrNull) ?: defaults.warmupSeconds,
                metadataSize = value("metadata-size", String::toIntOrNull) ?: defaults.metadataSize,
                metadataScope = argument("metadata-scope") ?: defaults.metadataScope,
                slowMicros = value("slow-us", String::toLongOrNull) ?: defaults.slowMicros,
                timelineMillis = value("timeline-ms", String::toIntOrNull) ?: defaults.timelineMillis,
                validation = argument("validation") ?: defaults.validation,
                clientValidation = value("client-validation", ::onOff) ?: defaults.clientValidation,
            )
        }
    }
}
