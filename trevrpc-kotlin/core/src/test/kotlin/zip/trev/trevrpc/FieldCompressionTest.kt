package zip.trev.trevrpc

import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.CodingErrorAction
import kotlin.random.Random

class FieldCompressionTest {
    /** Encodes [messages] as one direction and decodes them, checking every message round-trips; returns the payload sizes. */
    private fun roundTrip(messages: List<ByteArray>): List<Int> {
        val sender = FieldEncoder()
        val receiver = FieldDecoder()
        return messages.mapIndexed { i, message ->
            val payload = checkNotNull(sender.encode(message)) { "message $i was declined" }
            assertArrayEquals(message, receiver.decode(payload, 1 shl 20), "message $i")
            assertTrue(receiver.memory() <= FIELD_DECODER_MEMORY && sender.memory() <= FIELD_ENCODER_MEMORY, "message $i: memory")
            assertTrue(sender.held in 1..FIELD_ENCODER_MEMORY, "message $i: the sender holds ${sender.held} bytes")
            payload.size
        }
    }

    @Test
    fun `random messages round trip`() {
        for (seed in 0 until 40) {
            val rng = Random(seed)
            val sender = FieldEncoder()
            val receiver = FieldDecoder()
            for (i in 0 until 300) {
                val original = randomFieldMessage(rng, 0)
                val payload = sender.encode(original)
                if (payload == null) {
                    // Random structures use up the slots; nothing else may decline a canonical message.
                    assertFalse(
                        sender.shared.slotCount + 64 <= FIELD_MAX_SLOTS && sender.shared.types + 16 <= FIELD_MAX_TYPES,
                        "seed $seed, message $i: declined with ${sender.shared.slotCount} slots and ${sender.shared.types} types",
                    )
                    continue
                }
                assertArrayEquals(original, receiver.decode(payload, 1 shl 20), "seed $seed, message $i")
                assertTrue(receiver.memory() <= FIELD_DECODER_MEMORY && sender.memory() <= FIELD_ENCODER_MEMORY, "seed $seed, message $i")
                assertTrue(sender.held in 1..FIELD_ENCODER_MEMORY, "seed $seed, message $i: the sender holds ${sender.held} bytes")
            }
        }
    }

    @Test
    fun `a correlated stream shrinks`() {
        // A clock, a price in cents, a constant name and a repeated nested label.
        val messages =
            List(500) { i ->
                val label = lengthDelimited(1, "host".encodeToByteArray()) + lengthDelimited(2, "web-01".encodeToByteArray())
                lengthDelimited(1, "AAPL1".encodeToByteArray()) +
                    varintField(2, 1_790_000_000_000L + i * 1000L) +
                    doubleField(3, (10_000 + i % 7) / 100.0) +
                    lengthDelimited(4, label)
            }
        val sizes = roundTrip(messages)
        assertTrue(sizes[499] * 4 <= messages[499].size, "${sizes[499]} of ${messages[499].size} bytes")
    }

    @Test
    fun `the encoder declines what it cannot reproduce`() {
        val encoder = FieldEncoder()
        // An overlong varint, a group, a truncated field, field number 0.
        for (message in listOf(
            byteArrayOf(0x08, 0x81.toByte(), 0x00),
            byteArrayOf(0x0b, 0x0c),
            byteArrayOf(0x0a, 0x05, 'a'.code.toByte()),
            byteArrayOf(0, 1),
        )) {
            assertNull(encoder.encode(message), message.joinToString(" "))
        }
        // Then encodes normally.
        checkNotNull(encoder.encode(byteArrayOf(0x08, 0x01)))
    }

    @Test
    fun `nested message lengths widen past 127 bytes`() {
        val messages =
            listOf(125, 126, 127, 128, 300, 20_000).map { n ->
                lengthDelimited(6, lengthDelimited(1, ByteArray(n) { 0xff.toByte() }))
            }
        roundTrip(messages)
    }

    @Test
    fun `storing starts and stops`() {
        // 400 random IDs, then four values repeating, then random IDs again.
        val rng = Random(7)
        val messages =
            List(1600) { i ->
                val value = if (i in 400 until 1200) (i % 4).toLong() else rng.nextLong()
                lengthDelimited(5, ByteSink(8).apply { littleEndian(value, 8) }.toByteArray())
            }
        val sizes = roundTrip(messages)
        // Stored again: a layout reference and a value reference.
        assertEquals(2, sizes[1199], "${sizes.subList(1190, 1200)}")
        // Back to literals: the reference, the length and eight bytes.
        assertEquals(10, sizes[1599], "${sizes.subList(1590, 1600)}")
    }

    /**
     * Pins the order in which an encoder applies a slot's change of encoding and introduces the slots
     * of a new layout: the receiver reads the layout first, and the number of slots that store decides
     * the encoding a new slot starts with.
     */
    @Test
    fun `announcements follow the layout`() {
        for (stopping in listOf(true, false)) {
            val rng = Random(3)
            val sender = FieldEncoder()
            val receiver = FieldDecoder()

            // Fields 1 to fields are constant but the sixteenth, whose value is random or the constant "shadow".
            fun message(
                fields: Int,
                random: Boolean,
            ): ByteArray {
                var m = ByteArray(0)
                for (field in 1..fields) {
                    var value = "constant-$field".encodeToByteArray()
                    if (field == 16) {
                        value =
                            if (random) {
                                ByteSink(8).apply { littleEndian(rng.nextLong(), 8) }.toByteArray()
                            } else {
                                "shadow"
                                    .encodeToByteArray()
                            }
                    }
                    m += lengthDelimited(field.toLong(), value)
                }
                return m
            }

            fun send(m: ByteArray) {
                val payload = checkNotNull(sender.encode(m))
                assertArrayEquals(m, receiver.decode(payload, 1 shl 20))
            }
            // The first sixteen string slots store, the sixteenth of them without a hit, which makes the
            // sender announce that it stops storing it once its table is full, with every value a miss.
            repeat(FIELD_MAX_TABLE_ENTRIES) { send(message(16, true)) }
            if (stopping) {
                // That announcement comes with a message that has a new field, whose slot starts literal
                // on the receiver's side, where it follows the layout, and on the sender's, where the slot
                // that stops is still counted.
                send(message(17, true))
                assertEquals(LITERAL, sender.shared.at(16).mode)
                continue
            }
            // The sixteenth slot, now literal, sees its values hit its shadow table, which makes the
            // sender want to announce that it stores again, with a message that has a new field. The new
            // slot starts storing, since only fifteen do when the receiver reads the layout, and the
            // announcement, which would make a seventeenth store, is not made.
            repeat(8) { send(message(16, false)) }
            send(message(17, false))
            assertEquals(STORED, sender.shared.at(16).mode)
            assertEquals(LITERAL, sender.shared.at(15).mode)
        }
    }

    @Test
    fun `a message past the limit is too large, and the limit counts what the decoder wrote`() {
        var message = ByteArray(0)
        repeat(50) { message += lengthDelimited(1, ByteArray(60) { 'z'.code.toByte() }) }
        val payload = checkNotNull(FieldEncoder().encode(message))
        assertThrows(FieldTooLargeException::class.java) { FieldDecoder().decode(payload, 1000) }
        assertArrayEquals(message, FieldDecoder().decode(payload, message.size))
        assertThrows(FieldTooLargeException::class.java) { FieldDecoder().decode(payload, message.size - 1) }
    }

    @Test
    fun `a decoder is unusable after an error`() {
        val encoder = FieldEncoder()
        val decoder = FieldDecoder()
        val payload = checkNotNull(encoder.encode(byteArrayOf(0x08, 0x01)))
        assertThrows(FieldFormatException::class.java) { decoder.decode(payload.copyOf(payload.size - 1), 1 shl 10) }
        assertThrows(FieldFormatException::class.java) { decoder.decode(payload, 1 shl 10) }
    }

    @Test
    fun `corrupt payloads never crash a decoder`() {
        val rng = Random(99)
        val encoder = FieldEncoder()
        val payloads = List(200) { checkNotNull(encoder.encode(randomFieldMessage(rng, 0))) { "message $it was declined" } }
        for (trial in 0 until 2000) {
            val decoder = FieldDecoder()
            val corruptAt = rng.nextInt(payloads.size)
            for ((i, original) in payloads.withIndex()) {
                var payload = original.copyOf()
                if (i == corruptAt && payload.isNotEmpty()) {
                    payload =
                        when (trial % 3) {
                            0 -> {
                                val at = rng.nextInt(payload.size)
                                payload.also { it[at] = (it[at].toInt() xor (1 shl rng.nextInt(8))).toByte() }
                            }

                            1 -> {
                                payload.copyOf(rng.nextInt(payload.size))
                            }

                            else -> {
                                payload + rng.nextInt(256).toByte()
                            }
                        }
                }
                try {
                    decoder.decode(payload, 1 shl 16)
                } catch (_: FieldFormatException) {
                    break
                } catch (_: FieldTooLargeException) {
                    break
                }
                assertTrue(decoder.memory() <= FIELD_DECODER_MEMORY, "trial $trial: memory ${decoder.memory()}")
            }
        }
    }

    @Test
    fun `varints and zigzag cover the whole 64-bit range`() {
        for (x in listOf(0L, 1, 127, 128, 300, 0xffffffffL, Long.MAX_VALUE, Long.MIN_VALUE, -1L)) {
            val encoded = protoVarint(x)
            assertEquals(encoded.size, varintLength(encoded, 0, encoded.size), "$x")
            assertEquals(encoded.size, canonicalVarintLength(encoded, 0, encoded.size), "$x")
            assertEquals(encoded.size, varintSize(x), "$x")
            assertEquals(x, varintValue(encoded, 0, encoded.size), "$x")
            assertEquals(x, unzigzag(zigzag(x)), "$x does not survive zigzag")
        }
        assertEquals(1L, zigzag(-1))
        assertEquals(-1L, unzigzag(1))
        assertEquals(-1L, zigzag(Long.MIN_VALUE))
        assertEquals(Long.MIN_VALUE, unzigzag(-1))

        fun bytes(vararg values: Int) = ByteArray(values.size) { values[it].toByte() }
        // The length a varint takes and whether it is canonical, as (length, canonical length).
        val cases =
            mapOf(
                "overlong" to (bytes(0x80, 0x00) to (2 to -1)),
                "too big" to (bytes(0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02) to (-1 to -1)),
                "ten bytes" to (bytes(0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01) to (10 to 10)),
                "eleven" to (bytes(0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00) to (-1 to -1)),
                "truncated" to (bytes(0x80) to (-1 to -1)),
                "empty" to (ByteArray(0) to (-1 to -1)),
            )
        for ((name, case) in cases) {
            val (input, expected) = case
            assertEquals(expected.first, varintLength(input, 0, input.size), "$name length")
            assertEquals(expected.second, canonicalVarintLength(input, 0, input.size), "$name canonical length")
        }
        // A varint is read only up to the end it is given.
        assertEquals(-1, varintLength(bytes(0x80, 0x01), 0, 1))
    }

    @Test
    fun `decimals use binary rounding`() {
        // n / 10^e in binary64, and for a float rounded again to binary32.
        data class Case(
            val width: Int,
            val n: Long,
            val exp: Int,
            val want: Long,
        )
        for (
        case in
        listOf(
            Case(8, 12345, 2, 123.45.toRawBits()),
            Case(8, -1, 9, (-1e-9).toRawBits()),
            Case(4, 12345, 2, 123.45f.toRawBits().toLong() and 0xffffffffL),
            Case(4, 1, 1, 0.1f.toRawBits().toLong() and 0xffffffffL),
            Case(8, 0, 3, 0),
            // The decimal integer is converted to binary64 exactly up to 2^53, and rounds past it.
            Case(8, 9_007_199_254_740_991L, 0, 9_007_199_254_740_991.0.toRawBits()),
        )
        ) {
            assertEquals(case.want, unscale(case.width, case.n, case.exp), "$case")
            assertEquals(case.n, exactDecimal(case.width, case.want, case.exp), "$case")
        }
        for (bits in listOf(Double.NaN, Double.POSITIVE_INFINITY, -0.0, 1e300).map { it.toRawBits() }) {
            assertEquals(NOT_DECIMAL, exactDecimal(8, bits, 2), "$bits")
        }
        // A float's bits above 32 are no float.
        assertEquals(NOT_DECIMAL, exactDecimal(4, 1L shl 32, 0))
        // Halves round away from zero, as the other runtimes' encoders do: 2.5 is 25 tenths.
        assertEquals(25L, exactDecimal(8, 2.5.toRawBits(), 1))
        assertEquals(-25L, exactDecimal(8, (-2.5).toRawBits(), 1))
    }

    @Test
    fun `a table drops its oldest values`() {
        val table = FieldTable()
        val index = LongIndex()
        for (i in 0 until 300) {
            val value = "value-%03d".format(i).encodeToByteArray()
            val number = table.inserted
            table.push(value, 0, value.size, index)
            index[hashFieldBytes(value, 0, value.size)] = number
            assertTrue(table.size <= FIELD_MAX_TABLE_ENTRIES && table.bytes <= FIELD_MAX_TABLE_BYTES, "after ${i + 1} values")
            assertArrayEquals(value, table.get(0), "newest")
        }
        assertEquals(FIELD_MAX_TABLE_ENTRIES, table.size)
        assertEquals(FIELD_MAX_TABLE_ENTRIES, index.size)
        assertEquals(0L, table.age(299))
        assertEquals(-1L, table.age(299 - FIELD_MAX_TABLE_ENTRIES.toLong()), "a dropped value is still found")
        assertNull(table.get(FIELD_MAX_TABLE_ENTRIES.toLong()))
        assertNull(table.get(-1))
        // Large values drop several at once.
        val big = ByteArray(FIELD_MAX_TABLE_BYTES) { 'x'.code.toByte() }
        table.push(big, 0, big.size, index)
        assertEquals(1, table.size)
        assertEquals(FIELD_MAX_TABLE_BYTES, table.bytes)
        assertEquals(FIELD_MAX_TABLE_ENTRIES, table.dropped)
    }

    @Test
    fun `the index finds, replaces and removes hashes like a map`() {
        val index = LongIndex()
        val model = HashMap<Long, Long>()
        val rng = Random(11)
        repeat(20_000) {
            // Few distinct keys, some of which collide in the table's buckets.
            val key = (rng.nextInt(300) * 0x10001L) or (rng.nextInt(4) * 0x4000_0000_0000_0000L)
            when (rng.nextInt(3)) {
                0 -> {
                    val number = rng.nextLong(1 shl 20)
                    index[key] = number
                    model[key] = number
                }

                1 -> {
                    index.remove(key)
                    model.remove(key)
                }

                else -> {
                    assertEquals(model[key] ?: -1L, index[key])
                }
            }
            assertEquals(model.size, index.size)
        }
        for ((key, number) in model) assertEquals(number, index[key])
        index.clear()
        assertEquals(0, index.size)
        assertEquals(-1L, index[model.keys.first()])
    }

    @Test
    fun `text is valid UTF-8 without control characters`() {
        val rng = Random(5)
        val decoder =
            Charsets.UTF_8
                .newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)

        fun valid(bytes: ByteArray): Boolean =
            try {
                decoder.reset()
                decoder.decode(ByteBuffer.wrap(bytes))
                bytes.isNotEmpty() && bytes.none { (it.toInt() and 0xff).let { b -> b < 0x20 || b == 0x7f } }
            } catch (_: CharacterCodingException) {
                false
            }
        // Bytes that mostly are UTF-8 sequences, with the edge cases of its ranges.
        val interesting =
            intArrayOf(0x41, 0x7f, 0x80, 0xbf, 0xc0, 0xc2, 0xdf, 0xe0, 0xa0, 0xed, 0x9f, 0xf0, 0x90, 0xf4, 0x8f, 0xf5, 0xff, 0x0a)
        repeat(20_000) {
            val bytes = ByteArray(rng.nextInt(6)) { interesting[rng.nextInt(interesting.size)].toByte() }
            assertEquals(valid(bytes), looksLikeText(bytes, 0, bytes.size), bytes.joinToString(" ") { "%02x".format(it) })
        }
        assertTrue(looksLikeText("héllo wörld, 日本語 😀".encodeToByteArray(), 0, "héllo wörld, 日本語 😀".encodeToByteArray().size))
        assertFalse(looksLikeText(ByteArray(0), 0, 0))
    }

    @Test
    fun `a value that parses as a canonical message is one`() {
        fun parses(value: ByteArray) = parsesAsMessage(value, 0, value.size)
        assertTrue(parses(varintField(1, 300) + lengthDelimited(2, "x".encodeToByteArray()) + doubleField(3, 1.5) + floatField(4, 2f)))
        assertTrue(parses(ByteArray(0)))
        assertFalse(parses(byteArrayOf(0x08, 0x81.toByte(), 0x00)), "overlong varint")
        assertFalse(parses(byteArrayOf(0x0b, 0x0c)), "a group")
        assertFalse(parses(byteArrayOf(0x0a, 0x05, 'a'.code.toByte())), "truncated")
        assertFalse(parses(byteArrayOf(0x00, 0x01)), "field number 0")
        assertFalse(parses(byteArrayOf(0x09, 1, 2, 3)), "a short fixed64")
    }

    // -----------------------------------------------------------------------
    // Golden vectors
    // -----------------------------------------------------------------------

    @Test
    fun `the decoder follows the golden vectors`() {
        val vectors = fieldVectors()
        var checked = 0
        for (name in fieldSequences(vectors, "fields")) {
            val (payloads, messages) = fieldSequence(vectors, "fields.$name")
            val decoder = FieldDecoder()
            payloads.forEachIndexed { i, payload ->
                assertArrayEquals(messages[i], decoder.decode(payload, DEFAULT_MAX_FRAME_SIZE), "fields.$name.$i")
                checked++
            }
        }
        for (name in fieldSequences(vectors, "bad")) {
            val (payloads, _) = fieldSequence(vectors, "bad.$name")
            val decoder = FieldDecoder()
            for (payload in payloads.dropLast(1)) {
                decoder.decode(payload, DEFAULT_MAX_FRAME_SIZE)
                checked++
            }
            assertThrows(FieldFormatException::class.java, { decoder.decode(payloads.last(), DEFAULT_MAX_FRAME_SIZE) }, "bad.$name")
            checked++
        }
        assertTrue(checked > 100, "checked only $checked vectors")
    }

    @Test
    fun `a golden message past the limit is too large`() {
        val (payloads, messages) = fieldSequence(fieldVectors(), "fields.nested")
        assertThrows(FieldTooLargeException::class.java) { FieldDecoder().decode(payloads[0], messages[0].size - 1) }
        assertArrayEquals(messages[0], FieldDecoder().decode(payloads[0], messages[0].size))
    }

    @Test
    fun `the encoder reproduces the golden messages`() {
        val vectors = fieldVectors()
        for (name in fieldSequences(vectors, "fields")) {
            roundTrip(fieldSequence(vectors, "fields.$name").second)
        }
    }

    // -----------------------------------------------------------------------
    // What the sender holds
    // -----------------------------------------------------------------------

    /** Recounts what the encoder's state holds, as [FieldEncoder.held] counts it as the state changes. */
    private fun heldBy(encoder: FieldEncoder): Int {
        var held = encoder.stats.size * FIELD_SLOT_COST
        for (key in encoder.layoutKeys) if (key != null) held += FIELD_LAYOUT_COST + key.size * FIELD_LAYOUT_FIELD_COST
        for (i in encoder.stats.indices) {
            held += (
                encoder.shared
                    .at(i)
                    .table
                    ?.cost() ?: 0
            ) + encoder.stats[i].shadow.cost()
        }
        return held
    }

    @Test
    fun `the encoder counts what its state holds`() {
        for (seed in 0 until 20) {
            val rng = Random(seed + 1000)
            val encoder = FieldEncoder()
            assertEquals(0, encoder.held)
            for (i in 0 until 400) {
                if (encoder.encode(randomFieldMessage(rng, 0)) == null) continue
                assertEquals(heldBy(encoder), encoder.held, "seed $seed, message $i")
            }
        }
        // Values that repeat make slots start and stop storing, which empties their tables.
        val rng = Random(77)
        val encoder = FieldEncoder()
        for (i in 0 until 1600) {
            val value = if (i in 400 until 1200) (i % 4).toLong() else rng.nextLong()
            checkNotNull(encoder.encode(lengthDelimited(5, ByteSink(8).apply { littleEndian(value, 8) }.toByteArray()))) {
                "message $i was declined"
            }
            assertEquals(heldBy(encoder), encoder.held, "message $i")
        }
    }
}
