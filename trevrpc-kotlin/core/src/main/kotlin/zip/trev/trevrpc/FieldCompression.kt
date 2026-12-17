package zip.trev.trevrpc

// This file is the decoder of field compression and the state both sides keep: FIELD_MESSAGE
// payloads, which encode a serialized protobuf message field by field against the earlier messages
// of its direction of a call. The format is the wire spec's ("Field Compression" in Protocol and
// Wire Format); the decoder is its reference here, as it is in the other runtimes, and the golden
// vectors in testdata/fields-golden-vectors.txt lock it. It is plain Kotlin on the JVM, so a client
// that configures no zstd offers field compression without loading zstd-jni.
//
// A payload is the message's layout (its tags and their kinds, or a reference to a layout sent
// before) and then each field's value, encoded by the field's slot: integers raw or as deltas,
// doubles and floats raw, combined by XOR with the previous value or as decimal deltas, strings,
// bytes and nested messages literally or as references to the slot's stored values.
//
// The receiver needs no schema: layouts say what kind each field is, and slots and nested types are
// numbered in the order layouts introduce them. It keeps no statistics either: the sender decides
// each slot's encoding and announces changes at the start of a message. How it decides is its own
// business, so the heuristics of [FieldEncoder] are not part of the format.
//
// Integers are 64 bits wide and held in a [Long], whose bits are the unsigned value: every
// operation on them wraps, and comparisons that matter are made unsigned.

// Limits, fixed by the format.

/** The nested message types a direction may introduce, the direction's message type included. */
internal const val FIELD_MAX_TYPES = 64

/** The slots a direction may introduce. */
internal const val FIELD_MAX_SLOTS = 256

/** The layouts a direction keeps; a new one replaces the oldest. */
internal const val FIELD_LAYOUTS = 32

/** The fields one layout may have. */
internal const val FIELD_MAX_LAYOUT_FIELDS = 128

/** How deeply messages may nest, the direction's message being depth 0. */
internal const val FIELD_MAX_DEPTH = 32

/** The values a storing slot keeps; a new value replaces the oldest ones it needs room for. */
internal const val FIELD_MAX_TABLE_ENTRIES = 128

/** The total size of the values a storing slot keeps. */
internal const val FIELD_MAX_TABLE_BYTES = 4096

/** The longest string or bytes value a slot stores. */
internal const val FIELD_MAX_STORED_BYTES = 64

/** The longest nested message a slot stores. */
internal const val FIELD_MAX_STORED_MESSAGE = 128

/** The slots that may store values at the same time. */
internal const val FIELD_MAX_STORING = 16

/** The largest decimal exponent of a double or float slot. */
internal const val FIELD_MAX_EXP = 9

/** What a layout field costs the sender's memory, besides the bytes it keeps for it. */
internal const val FIELD_STEP_SIZE = 16

/**
 * The most memory a direction's [FieldDecoder] can hold, in bytes: its stored values, layouts and
 * slots at their limits, with allocation overhead. The stream compression budget reserves it.
 */
internal const val FIELD_DECODER_MEMORY: Long =
    (
        FIELD_MAX_STORING * (FIELD_MAX_TABLE_BYTES + FIELD_MAX_TABLE_ENTRIES * 40) +
            FIELD_LAYOUTS * (FIELD_MAX_LAYOUT_FIELDS * FIELD_STEP_SIZE + 64) +
            FIELD_MAX_SLOTS * 128 +
            4096
    ).toLong()

/** Why a payload was rejected. The direction cannot continue after it, or after [FieldTooLargeException]. */
internal class FieldFormatException(
    message: String,
) : Exception(message, null, false, false)

/** A message that would be larger than the receiver allows. */
internal class FieldTooLargeException : Exception("field-compressed message is too large", null, false, false)

private const val BAD = "invalid FIELD_MESSAGE payload"

// Kinds: what a field is, which its tag's wire type and, for wire type 2, its layout entry say.

/** Wire type 0. */
internal const val KIND_VARINT = 0

/** Wire type 1: a double, fixed64 or sfixed64. */
internal const val KIND_I64 = 1

/** Wire type 5: a float, fixed32 or sfixed32. */
internal const val KIND_I32 = 2

/** Wire type 2, kind 0: a string, bytes, or a packed repeated field. */
internal const val KIND_BYTES = 3

/** Wire type 2, kind 1: a nested message, map entries included. */
internal const val KIND_MESSAGE = 4

/** The width in bytes of a fixed-width kind. */
internal fun kindWidth(kind: Int): Int =
    when (kind) {
        KIND_I64 -> 8
        KIND_I32 -> 4
        else -> 0
    }

/** Whether slots of [kind] store values. */
internal fun kindStores(kind: Int): Boolean = kind == KIND_BYTES || kind == KIND_MESSAGE

// Integer encodings.
internal const val INT_RAW = 0
internal const val INT_DELTA = 1
internal const val INT_DELTA2 = 2
internal const val INT_ZIGZAG = 3
internal const val INT_ZIGZAG_DELTA = 4

// Fixed-width encodings: raw and XOR; FIXED_DECIMAL + e is decimal with exponent e.
internal const val FIXED_RAW = 0
internal const val FIXED_XOR = 1
internal const val FIXED_DECIMAL = 2

// String, bytes and nested message encodings.
internal const val LITERAL = 0
internal const val STORED = 1

/** Whether [mode] is an encoding of slots of [kind]. */
internal fun validMode(
    kind: Int,
    mode: Int,
): Boolean =
    when (kind) {
        KIND_VARINT -> mode <= INT_ZIGZAG_DELTA
        KIND_I64, KIND_I32 -> mode <= FIXED_DECIMAL + FIELD_MAX_EXP
        else -> mode <= STORED
    }

// ---------------------------------------------------------------------------
// Varints and conversions
// ---------------------------------------------------------------------------

/**
 * The length of the varint at [pos] of [buf], which ends at [end], or -1 if it is cut short or its
 * value does not fit 64 bits. Any encoding of up to 10 bytes is accepted.
 */
internal fun varintLength(
    buf: ByteArray,
    pos: Int,
    end: Int,
): Int {
    var i = 0
    while (pos + i < end) {
        val b = buf[pos + i].toInt()
        // The tenth byte holds the value's 64th bit alone.
        if (i == 9) return if (b == 0 || b == 1) 10 else -1
        if (b >= 0) return i + 1
        i++
    }
    return -1
}

/** The value of the varint of [length] bytes at [pos] of [buf]. */
internal fun varintValue(
    buf: ByteArray,
    pos: Int,
    length: Int,
): Long {
    var x = 0L
    for (i in 0 until length) x = x or ((buf[pos + i].toLong() and 0x7f) shl (7 * i))
    return x
}

/** The size of the minimal varint of [x]. */
internal fun varintSize(x: Long): Int = (63 - java.lang.Long.numberOfLeadingZeros(x)) / 7 + 1

internal fun zigzag(x: Long): Long = (x shl 1) xor (x shr 63)

internal fun unzigzag(x: Long): Long = (x ushr 1) xor -(x and 1)

/** Whether the [length] bytes at [offset] of [a] equal all of [b]. */
internal fun rangeEquals(
    a: ByteArray,
    offset: Int,
    length: Int,
    b: ByteArray,
): Boolean {
    if (length != b.size) return false
    for (i in 0 until length) if (a[offset + i] != b[i]) return false
    return true
}

private val POW10 = doubleArrayOf(1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9)

private fun pow10(exp: Int): Double = if (exp >= POW10.size) 1.0 else POW10[exp]

/**
 * The value n / 10^exp as a double's bits (width 8) or a float's (width 4): n converted to binary64,
 * divided in binary64 and, for a float, converted to binary32, all rounding to the nearest, ties to
 * even.
 */
internal fun unscale(
    width: Int,
    n: Long,
    exp: Int,
): Long {
    val v = n.toDouble() / pow10(exp)
    return if (width == 8) v.toRawBits() else v.toFloat().toRawBits().toLong() and 0xffffffffL
}

/** What [exactDecimal] returns when there is no such integer. */
internal const val NOT_DECIMAL: Long = Long.MIN_VALUE

/** Rounds to the nearest integer, halves away from zero. */
private fun roundHalfAway(x: Double): Double {
    val t = if (x < 0) Math.ceil(x) else Math.floor(x)
    return if (Math.abs(x - t) >= 0.5) t + Math.signum(x) else t
}

/**
 * The decimal integer that unscales exactly to the bits [raw] at [exp], or [NOT_DECIMAL] if there is
 * none.
 */
internal fun exactDecimal(
    width: Int,
    raw: Long,
    exp: Int,
): Long {
    val v: Double
    if (width == 8) {
        v = Double.fromBits(raw)
    } else {
        if (raw ushr 32 != 0L) return NOT_DECIMAL
        v = Float.fromBits(raw.toInt()).toDouble()
    }
    if (v.isNaN() || v.isInfinite()) return NOT_DECIMAL
    val n = roundHalfAway(v * pow10(exp))
    if (Math.abs(n) >= 9_007_199_254_740_992.0) return NOT_DECIMAL
    val i = n.toLong()
    return if (unscale(width, i, exp) == raw) i else NOT_DECIMAL
}

// ---------------------------------------------------------------------------
// Buffers and tables
// ---------------------------------------------------------------------------

/** A growable byte buffer the codec writes into. */
internal class ByteSink(
    private val initialSize: Int = 256,
) {
    var buf = ByteArray(initialSize)
        private set
    var len = 0

    private fun ensure(extra: Int) {
        val needed = len.toLong() + extra
        if (needed > buf.size) {
            if (needed > MAX_ARRAY) throw FieldTooLargeException()
            buf = buf.copyOf(maxOf(needed, minOf(buf.size.toLong() * 2, MAX_ARRAY.toLong())).toInt())
        }
    }

    fun byte(b: Int) {
        ensure(1)
        buf[len++] = b.toByte()
    }

    fun bytes(
        src: ByteArray,
        offset: Int,
        length: Int,
    ) {
        ensure(length)
        System.arraycopy(src, offset, buf, len, length)
        len += length
    }

    fun bytes(src: ByteArray) = bytes(src, 0, src.size)

    fun bytes(src: ByteSink) = bytes(src.buf, 0, src.len)

    /** Appends [x] as a minimal varint. */
    fun varint(x: Long) {
        ensure(10)
        var v = x
        while (v and 0x7fL.inv() != 0L) {
            buf[len++] = ((v and 0x7f) or 0x80).toByte()
            v = v ushr 7
        }
        buf[len++] = v.toByte()
    }

    /** Appends the low [width] bytes of [x], little-endian. */
    fun littleEndian(
        x: Long,
        width: Int,
    ) {
        ensure(width)
        for (i in 0 until width) buf[len++] = (x ushr (8 * i)).toByte()
    }

    /** Opens [extra] bytes at [offset], moving what follows them up; the new bytes are junk. */
    fun open(
        offset: Int,
        extra: Int,
    ) {
        ensure(extra)
        System.arraycopy(buf, offset, buf, offset + extra, len - offset)
        len += extra
    }

    fun toByteArray(): ByteArray = buf.copyOf(len)

    /** Drops the buffer's capacity, which a large message grew. */
    fun shrink() {
        buf = ByteArray(initialSize)
        len = 0
    }

    private companion object {
        const val MAX_ARRAY = Int.MAX_VALUE - 8
    }
}

/**
 * A map from the hash of a value of a table to its number, which the sender keeps to find a value
 * without comparing it with every stored one. Numbers are not negative.
 */
internal class LongIndex {
    private var keys = LongArray(0)
    private var numbers = LongArray(0)
    var size = 0
        private set

    private fun home(key: Long): Int = (key xor (key ushr 32)).toInt() and (keys.size - 1)

    private fun find(key: Long): Int {
        if (size == 0) return -1
        var i = home(key)
        while (true) {
            if (numbers[i] < 0) return -1
            if (keys[i] == key) return i
            i = (i + 1) and (keys.size - 1)
        }
    }

    /** The number of the value hashing to [key], or -1. */
    operator fun get(key: Long): Long {
        val i = find(key)
        return if (i < 0) -1 else numbers[i]
    }

    operator fun set(
        key: Long,
        number: Long,
    ) {
        val found = find(key)
        if (found >= 0) {
            numbers[found] = number
            return
        }
        if ((size + 1) * 2 > keys.size) grow()
        var i = home(key)
        while (numbers[i] >= 0) i = (i + 1) and (keys.size - 1)
        keys[i] = key
        numbers[i] = number
        size++
    }

    private fun grow() {
        val oldKeys = keys
        val oldNumbers = numbers
        keys = LongArray(maxOf(16, oldKeys.size * 2))
        numbers = LongArray(keys.size) { -1 }
        size = 0
        for (i in oldKeys.indices) if (oldNumbers[i] >= 0) set(oldKeys[i], oldNumbers[i])
    }

    fun remove(key: Long) {
        var i = find(key)
        if (i < 0) return
        size--
        val mask = keys.size - 1
        var j = i
        while (true) {
            j = (j + 1) and mask
            if (numbers[j] < 0) break
            val h = home(keys[j])
            // An entry whose home lies cyclically in (i, j] stays where it is.
            val stays = if (i <= j) h in (i + 1)..j else h > i || h <= j
            if (stays) continue
            keys[i] = keys[j]
            numbers[i] = numbers[j]
            i = j
        }
        numbers[i] = -1
    }

    fun clear() {
        numbers.fill(-1)
        size = 0
    }
}

/**
 * A slot's stored values, oldest first. A reference names a value by its age: 0 is the newest.
 */
internal class FieldTable {
    // values[head until end] are the values; the ones before head were dropped.
    private var values = arrayOfNulls<ByteArray>(8)
    private var head = 0
    private var end = 0

    /** The total size of the values. */
    var bytes = 0
        private set

    /** The values ever stored, which numbers them from 0. */
    var inserted = 0L
        private set

    /** How many values the last [push] dropped, and their total size. */
    var dropped = 0
        private set
    var droppedBytes = 0
        private set

    val size: Int
        get() = end - head

    fun clear() {
        values.fill(null, 0, end)
        head = 0
        end = 0
        bytes = 0
        inserted = 0
    }

    /**
     * Stores the [length] bytes at [offset] of [src], first dropping the oldest values until it has
     * room for it in a table of at most [maxEntries] values and [maxBytes] bytes. The sender, which
     * keeps an index of the table by the values' hashes, passes it to have the dropped values removed
     * from it. [dropped] and [droppedBytes] say what it dropped.
     */
    fun push(
        src: ByteArray,
        offset: Int,
        length: Int,
        index: LongIndex? = null,
        maxEntries: Int = FIELD_MAX_TABLE_ENTRIES,
        maxBytes: Int = FIELD_MAX_TABLE_BYTES,
    ) {
        dropped = 0
        droppedBytes = 0
        var spare: ByteArray? = null
        while (size >= maxEntries || bytes + length > maxBytes) {
            if (size == 0) break
            val old = checkNotNull(values[head])
            values[head] = null
            head++
            bytes -= old.size
            dropped++
            droppedBytes += old.size
            if (index != null) {
                val number = inserted - size - 1
                val hash = hashFieldBytes(old, 0, old.size)
                if (index[hash] == number) index.remove(hash)
            }
            spare = old
        }
        if (head >= 64 && head * 2 >= end) {
            System.arraycopy(values, head, values, 0, end - head)
            values.fill(null, end - head, end)
            end -= head
            head = 0
        }
        if (end == values.size) values = values.copyOf(values.size * 2)
        // A dropped value of the same size gives its array to the new one.
        val stored = if (spare != null && spare.size == length) spare else ByteArray(length)
        System.arraycopy(src, offset, stored, 0, length)
        values[end++] = stored
        bytes += length
        inserted++
    }

    /** What the table counts toward what the sender's state holds. */
    fun cost(): Int = bytes + size * FIELD_ENTRY_COST

    /** The value of age [age], or null. */
    fun get(age: Long): ByteArray? = if (age < 0 || age >= size) null else values[end - 1 - age.toInt()]

    /** The age of the value numbered [number] if it is still stored, else -1. */
    fun age(number: Long): Long {
        if (number >= inserted) return -1
        val age = inserted - number - 1
        return if (age < size) age else -1
    }

    /** Estimates the table's memory, roughly. */
    fun memory(): Int = bytes + size * 40
}

/** What the sender counts toward what its state holds for each stored value beyond its bytes. */
internal const val FIELD_ENTRY_COST = 64

/** A slot's values, as both sides keep them. */
internal class FieldSlot(
    val kind: Int,
    val child: Int,
    var mode: Int,
) {
    // A varint slot's previous value and its deltas.
    var prev = 0L
    var delta = 0L
    var zigzagDelta = 0L

    // A decimal slot's previous decimal integer; prev holds the previous bits.
    var prevN = 0L

    // A string, bytes or message slot's stored values.
    val table: FieldTable? = if (kindStores(kind)) FieldTable() else null

    val storing: Boolean
        get() = kindStores(kind) && mode == STORED

    /** Whether the table has no room for a value of the longest size it stores without dropping one. */
    fun tableFull(): Boolean {
        val table = table ?: return false
        val longest = if (kind == KIND_MESSAGE) FIELD_MAX_STORED_MESSAGE else FIELD_MAX_STORED_BYTES
        return table.size >= FIELD_MAX_TABLE_ENTRIES || table.bytes + longest > FIELD_MAX_TABLE_BYTES
    }

    /** Switches to [newMode], as an announcement says, on both sides. */
    fun switchMode(newMode: Int) {
        if (newMode == mode) return
        mode = newMode
        if (table != null) {
            table.clear()
        } else if (kind == KIND_I64 || kind == KIND_I32) {
            prevN = 0
        }
    }
}

/** A layout: the tags and slots of a message's fields, in order. */
internal class FieldLayout(
    val ty: Int,
    /** Each field's tag, as protobuf writes it. */
    val tags: Array<ByteArray>,
    val slots: IntArray,
) {
    val count: Int
        get() = slots.size
}

/** The slots by their key: the type, kind and tag of a field. It holds at most [FIELD_MAX_SLOTS] keys. */
internal class SlotMap {
    private val tags = LongArray(CAPACITY)
    private val metas = IntArray(CAPACITY)
    private val slots = IntArray(CAPACITY) { -1 }
    var size = 0
        private set

    private fun home(
        meta: Int,
        tag: Long,
    ): Int {
        val h = (tag * -0x61c8864680b583ebL) xor (meta.toLong() * 0x2545f4914f6cdd1dL)
        return (h xor (h ushr 29)).toInt() and (CAPACITY - 1)
    }

    /** The slot of [tag] of [kind] in type [ty], or -1. */
    fun find(
        ty: Int,
        kind: Int,
        tag: Long,
    ): Int {
        val meta = ty shl 3 or kind
        var i = home(meta, tag)
        while (true) {
            if (slots[i] < 0) return -1
            if (metas[i] == meta && tags[i] == tag) return slots[i]
            i = (i + 1) and (CAPACITY - 1)
        }
    }

    fun put(
        ty: Int,
        kind: Int,
        tag: Long,
        slot: Int,
    ) {
        val meta = ty shl 3 or kind
        var i = home(meta, tag)
        while (slots[i] >= 0) i = (i + 1) and (CAPACITY - 1)
        tags[i] = tag
        metas[i] = meta
        slots[i] = slot
        size++
    }

    fun clear() {
        slots.fill(-1)
        size = 0
    }

    private companion object {
        const val CAPACITY = 2 * FIELD_MAX_SLOTS
    }
}

/** The slots and layouts a direction has introduced, which both sides keep alike. */
internal class FieldShared {
    val slots = arrayOfNulls<FieldSlot>(FIELD_MAX_SLOTS)
    var slotCount = 0
        private set

    /** Finds a layout entry's slot. */
    val keys = SlotMap()
    var types = 1
        private set
    val layouts = arrayOfNulls<FieldLayout>(FIELD_LAYOUTS)
    var layoutCount = 0
        private set
    var nextLayout = 0
        private set
    var storing = 0
        private set

    fun at(index: Int): FieldSlot = checkNotNull(slots[index])

    /** The slot of [tag] in type [ty] with [kind], introduced if new, or -1 if the limits do not allow it. */
    fun slot(
        ty: Int,
        tag: Long,
        kind: Int,
    ): Int {
        val known = keys.find(ty, kind, tag)
        if (known >= 0) return known
        if (slotCount >= FIELD_MAX_SLOTS) return -1
        var child = 0
        if (kind == KIND_MESSAGE) {
            if (types >= FIELD_MAX_TYPES) return -1
            types++
            child = types - 1
        }
        val slot = slotCount++
        // A new string, bytes or message slot stores its values while fewer than FIELD_MAX_STORING slots do.
        var mode = LITERAL
        if (kindStores(kind) && storing < FIELD_MAX_STORING) {
            mode = STORED
            storing++
        }
        slots[slot] = FieldSlot(kind, child, mode)
        keys.put(ty, kind, tag, slot)
        return slot
    }

    fun pushLayout(layout: FieldLayout) {
        val pos = nextLayout
        nextLayout = (pos + 1) % FIELD_LAYOUTS
        layouts[pos] = layout
        if (pos >= layoutCount) layoutCount = pos + 1
    }

    /**
     * Applies an announcement to [slot], keeping count of the slots that store. An invalid one,
     * including one that would make too many slots store, changes nothing.
     */
    fun announce(
        slot: Int,
        mode: Int,
    ): Boolean {
        if (slot < 0 || slot >= slotCount) return false
        val s = at(slot)
        if (!validMode(s.kind, mode)) return false
        val was = s.storing
        val will = kindStores(s.kind) && mode == STORED
        if (will && !was && storing >= FIELD_MAX_STORING) return false
        s.switchMode(mode)
        if (will && !was) {
            storing++
        } else if (was && !will) {
            storing--
        }
        return true
    }

    /** Estimates the memory of the state, roughly. */
    fun memory(): Int {
        var total = keys.size * 32
        for (i in 0 until slotCount) {
            total += 96
            at(i).table?.let { total += it.memory() }
        }
        for (i in 0 until layoutCount) total += checkNotNull(layouts[i]).count * FIELD_STEP_SIZE + 64
        return total
    }
}

// ---------------------------------------------------------------------------
// Decoding
// ---------------------------------------------------------------------------

/** The integer in encoding [mode] from its [code], given the slot's previous value and deltas. */
private fun decodeInt(
    mode: Int,
    code: Long,
    prev: Long,
    delta: Long,
    zigzagDelta: Long,
): Long =
    when (mode) {
        INT_RAW -> code
        INT_DELTA -> prev + unzigzag(code)
        INT_DELTA2 -> prev + (delta + unzigzag(code))
        INT_ZIGZAG -> zigzag(unzigzag(prev) + unzigzag(code))
        else -> zigzag(unzigzag(prev) + (zigzagDelta + unzigzag(code)))
    }

/**
 * One direction's field-compression state, from its receiver's side. After an error it is unusable:
 * every later payload fails. One thread at a time may use it.
 */
internal class FieldDecoder {
    private val shared = FieldShared()
    private var failed = false

    // A new layout's tags and kinds.
    private val entryTags = LongArray(FIELD_MAX_LAYOUT_FIELDS)
    private val entryKinds = IntArray(FIELD_MAX_LAYOUT_FIELDS)

    // What is left of the payload being decoded, and the message so far.
    private var input = ByteArray(0)
    private var pos = 0
    private val out = ByteSink()
    private var max = 0

    /** Estimates the memory the decoder holds now, roughly; it never exceeds [FIELD_DECODER_MEMORY]. */
    fun memory(): Int = shared.memory()

    /**
     * Decodes the payload of a FIELD_MESSAGE into its message. A message that would be larger than
     * [maxSize] is rejected with [FieldTooLargeException] as soon as decoding passes that size, and
     * any other fault with a [FieldFormatException]; either way the decoder is unusable after it.
     */
    fun decode(
        payload: ByteArray,
        maxSize: Int,
    ): ByteArray {
        if (failed) throw FieldFormatException("field compression state is unusable after an error")
        input = payload
        pos = 0
        out.len = 0
        max = maxSize
        try {
            message(0, 0)
            if (pos != input.size) throw FieldFormatException("FIELD_MESSAGE payload has bytes after its message")
            return out.toByteArray()
        } catch (error: Exception) {
            failed = true
            throw error
        } finally {
            input = EMPTY
            if (out.buf.size > MAX_RETAINED) out.shrink()
        }
    }

    private fun uvarint(): Long {
        val length = varintLength(input, pos, input.size)
        if (length < 0) throw FieldFormatException(BAD)
        val x = varintValue(input, pos, length)
        pos += length
        return x
    }

    private fun take(n: Int): Int {
        if (n < 0 || n > input.size - pos) throw FieldFormatException(BAD)
        val at = pos
        pos += n
        return at
    }

    private fun takeLittleEndian(width: Int): Long {
        val at = take(width)
        var x = 0L
        for (i in 0 until width) x = x or ((input[at + i].toLong() and 0xff) shl (8 * i))
        return x
    }

    /** Reads a new layout of type [ty], introducing its slots and nested types. */
    private fun readLayout(ty: Int): FieldLayout {
        val count = uvarint()
        if (count < 0 || count > FIELD_MAX_LAYOUT_FIELDS) throw FieldFormatException("layout has too many fields")
        val n = count.toInt()
        for (i in 0 until n) {
            val tag = uvarint()
            val kind =
                when ((tag and 7).toInt()) {
                    0 -> {
                        KIND_VARINT
                    }

                    1 -> {
                        KIND_I64
                    }

                    5 -> {
                        KIND_I32
                    }

                    2 -> {
                        when (input[take(1)].toInt()) {
                            0 -> KIND_BYTES
                            1 -> KIND_MESSAGE
                            else -> throw FieldFormatException("layout field has an unknown kind")
                        }
                    }

                    else -> {
                        throw FieldFormatException("layout field has an unsupported wire type")
                    }
                }
            if (tag ushr 3 == 0L) throw FieldFormatException("layout field has field number 0")
            entryTags[i] = tag
            entryKinds[i] = kind
        }
        val tags = Array(n) { ByteArray(0) }
        val slots = IntArray(n)
        for (i in 0 until n) {
            val slot = shared.slot(ty, entryTags[i], entryKinds[i])
            if (slot < 0) throw FieldFormatException("layout introduces too many slots or types")
            slots[i] = slot
            val tag = ByteSink(10)
            tag.varint(entryTags[i])
            tags[i] = tag.toByteArray()
        }
        return FieldLayout(ty, tags, slots).also(shared::pushLayout)
    }

    private fun announcements() {
        var remaining = uvarint()
        while (remaining != 0L) {
            val slot = uvarint()
            val mode = input[take(1)].toInt() and 0xff
            if (slot < 0 || slot > Int.MAX_VALUE || !shared.announce(slot.toInt(), mode)) {
                throw FieldFormatException("announcement names no slot, or an encoding it lacks")
            }
            remaining--
        }
    }

    private fun message(
        ty: Int,
        depth: Int,
    ) {
        if (depth > FIELD_MAX_DEPTH) throw FieldFormatException("messages nest too deeply")
        var reference = uvarint()
        val announced = depth == 0 && (reference and 1) == 1L
        if (depth == 0) reference = reference ushr 1
        val layout: FieldLayout
        if (reference == 0L) {
            layout = readLayout(ty)
        } else {
            val index = reference - 1
            if (index < 0 || index >= shared.layoutCount) throw FieldFormatException("reference to a layout that does not exist")
            layout = checkNotNull(shared.layouts[index.toInt()])
            if (layout.ty != ty) throw FieldFormatException("reference to a layout of another type")
        }
        if (announced) announcements()
        for (i in 0 until layout.count) {
            out.bytes(layout.tags[i])
            field(layout.slots[i], depth)
            if (out.len > max) throw FieldTooLargeException()
        }
    }

    /** Decodes the value of the slot's field and appends it as protobuf writes it. */
    private fun field(
        slot: Int,
        depth: Int,
    ) {
        if (slot >= shared.slotCount) throw FieldFormatException(BAD)
        val s = shared.at(slot)
        when (s.kind) {
            KIND_VARINT -> {
                val value = decodeInt(s.mode, uvarint(), s.prev, s.delta, s.zigzagDelta)
                s.delta = value - s.prev
                s.zigzagDelta = unzigzag(value) - unzigzag(s.prev)
                s.prev = value
                out.varint(value)
            }

            KIND_I64, KIND_I32 -> {
                val width = kindWidth(s.kind)
                val value = fixed(s, width)
                s.prev = value
                out.littleEndian(value, width)
            }

            KIND_BYTES -> {
                bytes(s)
            }

            else -> {
                nestedField(s, depth)
            }
        }
    }

    private fun nestedField(
        s: FieldSlot,
        depth: Int,
    ) {
        val stored = s.mode == STORED
        val code = if (stored) uvarint() else 0L
        if (code == 0L) {
            nested(s, stored, depth)
            return
        }
        val value = checkNotNull(s.table).get(code - 1) ?: throw FieldFormatException("reference to a value that does not exist")
        out.varint(value.size.toLong())
        out.bytes(value)
    }

    /**
     * Decodes a nested message in place behind a one-byte length, which is widened in the rare case
     * the message is 128 bytes or more, and stores it in a storing slot.
     */
    private fun nested(
        s: FieldSlot,
        store: Boolean,
        depth: Int,
    ) {
        val start = out.len
        out.byte(0)
        message(s.child, depth + 1)
        val body = start + 1
        val n = out.len - body
        if (store && n <= FIELD_MAX_STORED_MESSAGE) checkNotNull(s.table).push(out.buf, body, n)
        if (n < 0x80) {
            out.buf[start] = n.toByte()
            return
        }
        val extra = varintSize(n.toLong()) - 1
        out.open(body, extra)
        // The message moved up by extra bytes; the length takes its place and the byte before it.
        val length = ByteSink(10)
        length.varint(n.toLong())
        System.arraycopy(length.buf, 0, out.buf, start, extra + 1)
    }

    /** Reads a double's or float's bits in the slot's encoding. */
    private fun fixed(
        s: FieldSlot,
        width: Int,
    ): Long {
        when (s.mode) {
            FIXED_RAW -> {
                return takeLittleEndian(width)
            }

            FIXED_XOR -> {
                val control = input[take(1)].toInt() and 0xff
                val lead = control ushr 4
                val trail = control and 15
                if (lead == width && trail == 0) return s.prev
                val mid = width - (lead + trail)
                if (mid <= 0) throw FieldFormatException("XOR control byte out of range")
                val at = take(mid)
                var x = 0L
                for (i in 0 until mid) x = (x shl 8) or (input[at + i].toLong() and 0xff)
                return s.prev xor (x shl (trail * 8))
            }
        }
        val code = uvarint()
        return when {
            code == 1L -> {
                takeLittleEndian(width)
            }

            code and 1 == 0L -> {
                s.prevN += unzigzag(code ushr 1)
                unscale(width, s.prevN, s.mode - FIXED_DECIMAL)
            }

            else -> {
                throw FieldFormatException("decimal code is odd")
            }
        }
    }

    /** Reads a string or bytes value in the slot's encoding and appends it length-prefixed. */
    private fun bytes(s: FieldSlot) {
        if (s.mode != STORED) {
            literal(uvarint())
            return
        }
        val code = uvarint()
        if (code and 1 == 1L) {
            val n = code ushr 1
            literal(n)
            // The value is the n bytes literal just appended.
            if (n <= FIELD_MAX_STORED_BYTES) checkNotNull(s.table).push(out.buf, out.len - n.toInt(), n.toInt())
            return
        }
        val value = checkNotNull(s.table).get(code ushr 1) ?: throw FieldFormatException("reference to a value that does not exist")
        out.varint(value.size.toLong())
        out.bytes(value)
    }

    /** Copies [n] bytes of the payload to the message, length-prefixed. */
    private fun literal(n: Long) {
        if (n < 0 || n > Int.MAX_VALUE) throw FieldFormatException(BAD)
        val at = take(n.toInt())
        out.varint(n)
        out.bytes(input, at, n.toInt())
    }

    private companion object {
        val EMPTY = ByteArray(0)

        /** The buffer of a decoder is dropped after a message larger than this. */
        const val MAX_RETAINED = 64 * 1024
    }
}
