package zip.trev.trevrpc

import kotlin.random.Random

/** The field compression golden vectors in file order, every value decoded from hex. */
internal fun fieldVectors(): LinkedHashMap<String, ByteArray> {
    val vectors = LinkedHashMap<String, ByteArray>()
    checkNotNull(ScriptedTransport::class.java.classLoader.getResourceAsStream("fields-golden-vectors.txt"))
        .bufferedReader()
        .useLines { lines ->
            lines
                .map(String::trim)
                .filter { it.isNotEmpty() && !it.startsWith('#') }
                .forEach { line ->
                    val (name, value) = line.split('=', limit = 2).map(String::trim)
                    vectors[name] = hexBytes(value)
                }
        }
    check(vectors.isNotEmpty()) { "the fixture is empty" }
    return vectors
}

/** The names of the sequences of [kind] (`fields`, `zfields` or `bad`), in file order. */
internal fun fieldSequences(
    vectors: Map<String, ByteArray>,
    kind: String,
): List<String> =
    vectors.keys
        .map { it.split('.') }
        .filter { it[0] == kind }
        .map { it[1] }
        .distinct()

/** The payloads and messages of the sequence [prefix], such as `fields.quote`, in order; a sequence without messages has none. */
internal fun fieldSequence(
    vectors: Map<String, ByteArray>,
    prefix: String,
): Pair<List<ByteArray>, List<ByteArray>> {
    val payloads = mutableListOf<ByteArray>()
    val messages = mutableListOf<ByteArray>()
    var i = 0
    while (true) {
        payloads += vectors["$prefix.$i.payload"] ?: break
        messages += vectors["$prefix.$i.message"] ?: ByteArray(0)
        i++
    }
    return payloads to messages
}

internal fun protoVarint(x: Long): ByteArray = ByteSink(16).apply { varint(x) }.toByteArray()

internal fun protoTag(
    field: Long,
    wire: Long,
): ByteArray = protoVarint(field shl 3 or wire)

internal fun lengthDelimited(
    field: Long,
    value: ByteArray,
): ByteArray = protoTag(field, 2) + protoVarint(value.size.toLong()) + value

internal fun varintField(
    field: Long,
    value: Long,
): ByteArray = protoTag(field, 0) + protoVarint(value)

internal fun doubleField(
    field: Long,
    value: Double,
): ByteArray = protoTag(field, 1) + ByteSink(8).apply { littleEndian(value.toRawBits(), 8) }.toByteArray()

internal fun floatField(
    field: Long,
    value: Float,
): ByteArray = protoTag(field, 5) + ByteSink(4).apply { littleEndian(value.toRawBits().toLong() and 0xffffffffL, 4) }.toByteArray()

/** A random canonical message: varints, doubles, floats, strings, bytes and nested messages, with fields repeated and values that repeat across messages. */
internal fun randomFieldMessage(
    rng: Random,
    depth: Int,
): ByteArray {
    var m = ByteArray(0)
    repeat(rng.nextInt(8)) {
        val field = rng.nextInt(6) + 1L
        val kinds = if (depth < 3) 6 else 5
        m +=
            when (rng.nextInt(kinds)) {
                0 -> {
                    varintField(
                        field,
                        when (rng.nextInt(3)) {
                            0 -> rng.nextInt(4).toLong()
                            1 -> rng.nextInt(1000) + 1_790_000_000_000L
                            else -> rng.nextLong()
                        },
                    )
                }

                1 -> {
                    protoTag(field, 1) +
                        ByteSink(8)
                            .apply {
                                littleEndian(
                                    when (rng.nextInt(4)) {
                                        0 -> (rng.nextInt(100_000) / 100.0).toRawBits()
                                        1 -> Double.NaN.toRawBits()
                                        2 -> (-0.0).toRawBits()
                                        else -> rng.nextLong()
                                    },
                                    8,
                                )
                            }.toByteArray()
                }

                2 -> {
                    floatField(field, rng.nextInt(1000) / 10f)
                }

                3 -> {
                    lengthDelimited(
                        field,
                        when (rng.nextInt(3)) {
                            0 -> "value-${rng.nextInt(5)}".encodeToByteArray()
                            1 -> rng.nextBytes(rng.nextInt(80))
                            else -> "line one\nline two".encodeToByteArray()
                        },
                    )
                }

                4 -> {
                    // A long string, past every stored-value limit.
                    lengthDelimited(field, ByteArray(rng.nextInt(200) + 100) { 'x'.code.toByte() })
                }

                else -> {
                    lengthDelimited(field, randomFieldMessage(rng, depth + 1))
                }
            }
    }
    return m
}
