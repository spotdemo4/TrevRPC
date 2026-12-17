package zip.trev.trevrpc

// The sender of field compression: it parses a serialized protobuf message, decides how each of its
// fields is encoded from what each encoding would have cost the field's recent values, and writes
// the FIELD_MESSAGE payload that [FieldDecoder] reads. It only has to stay within the limits of the
// format and announce its changes; how it chooses is its own business, and these heuristics are the
// ones of the Go, Rust, JavaScript and Python runtimes, so every client compresses alike.
//
// Nothing here allocates per field: the parsed message lives in arrays that later messages reuse.

// Sender limits, not part of the format.

/**
 * The string, bytes and message slots whose would-be hits the sender tracks while they are literal,
 * in shadow tables of their own; slots beyond them only store while they start out storing.
 */
internal const val FIELD_MAX_SHADOWED = 32

/** Bounds of a shadow table: enough to see whether a slot's values repeat, which is all it is for. */
internal const val FIELD_SHADOW_ENTRIES = 32
internal const val FIELD_SHADOW_BYTES = 1024

// What the sender counts toward what its state holds ([FieldEncoder.held]) for each slot, each
// layout and each layout field; [FIELD_ENTRY_COST] is what each stored value costs beyond its bytes:
// the table's entry and the index's.
internal const val FIELD_SLOT_COST = 192
internal const val FIELD_LAYOUT_COST = 96
internal const val FIELD_LAYOUT_FIELD_COST = FIELD_STEP_SIZE + 24

/**
 * The most memory a direction's [FieldEncoder] can hold, in bytes: what the receiver holds, its
 * shadow tables and indexes, and its own view of the layouts and slots. Senders do not reserve it:
 * they reserve what the encoder's state holds, which [FieldEncoder.held] counts and stays below this.
 */
internal const val FIELD_ENCODER_MEMORY: Long =
    FIELD_DECODER_MEMORY +
        FIELD_MAX_SHADOWED * (FIELD_SHADOW_BYTES + FIELD_SHADOW_ENTRIES * 64) +
        FIELD_MAX_STORING * FIELD_MAX_TABLE_ENTRIES * 32 +
        FIELD_LAYOUTS * FIELD_MAX_LAYOUT_FIELDS * 24 +
        FIELD_MAX_SLOTS * 96

/** How much cheaper a candidate must have been than a slot's encoding before the sender switches to it: about half a byte per value. */
private const val SWITCH_MARGIN = 32

/** A string, bytes or message slot starts storing again once [STORE_HITS] of a window of [STORE_WINDOW] of its values would have been found in its table. */
private const val STORE_WINDOW = 8
private const val STORE_HITS = 2

/** How many values in a row a storing slot whose table is full may miss it before it stops. While the table has room, misses only fill it. */
private const val STOP_AFTER = 32

/** How many values a fixed-width slot skips looking for a decimal exponent after a search failed. */
private const val EXP_BACKOFF = 16

/** The arrays of the parsed message are dropped after one with more fields than this. */
private const val MAX_RETAINED_NODES = 4096

/** The buffer of the payload is dropped after one larger than this. */
private const val MAX_RETAINED_BYTES = 64 * 1024

private const val COST_MASK = 0xffffffffL

private fun fieldMix(
    h: Long,
    x: Long,
): Long = (java.lang.Long.rotateLeft(h, 5) xor x) * 0x517cc1b727220a95L

private const val HASH_P1 = -0x61c8864e7a143579L
private const val HASH_P2 = -0x3d4d51c2d82b14b1L
private const val HASH_P3 = 0x165667b19e3779f9L

private fun hashWord(
    h: Long,
    x: Long,
): Long = java.lang.Long.rotateLeft(h xor (x * HASH_P2), 31) * HASH_P1

/** Hashes the [length] bytes at [offset] of [b], which the sender's indexes find stored values by. */
internal fun hashFieldBytes(
    b: ByteArray,
    offset: Int,
    length: Int,
): Long {
    var h = length.toLong() * HASH_P3
    var i = offset
    val end = offset + length
    while (i + 8 <= end) {
        var x = 0L
        for (k in 7 downTo 0) x = (x shl 8) or (b[i + k].toLong() and 0xff)
        h = hashWord(h, x)
        i += 8
    }
    if (i < end) {
        var x = 0L
        var shift = 0
        while (i < end) {
            x = x or ((b[i++].toLong() and 0xff) shl shift)
            shift += 8
        }
        h = hashWord(h, x)
    }
    h = h xor (h ushr 33)
    h *= HASH_P2
    h = h xor (h ushr 29)
    h *= HASH_P3
    return h xor (h ushr 32)
}

/**
 * The length of the varint at [pos] of [buf], which ends at [end], or -1 if it is cut short, does not
 * fit 64 bits or is longer than necessary, so that writing its value back reproduces it.
 */
internal fun canonicalVarintLength(
    buf: ByteArray,
    pos: Int,
    end: Int,
): Int {
    val length = varintLength(buf, pos, end)
    return if (length < 0 || length != varintSize(varintValue(buf, pos, length))) -1 else length
}

/**
 * Whether the value in [start] until [end] reads as text: valid UTF-8 without control characters.
 * Such a value is sent as a string even when it also parses as a message.
 */
internal fun looksLikeText(
    buf: ByteArray,
    start: Int,
    end: Int,
): Boolean {
    if (start == end) return false
    var i = start
    while (i < end) {
        val b = buf[i].toInt() and 0xff
        if (b < 0x20 || b == 0x7f) return false
        if (b < 0x80) {
            i++
            continue
        }
        // The range the first continuation byte may take, and how many continuation bytes follow.
        var low = 0x80
        var high = 0xbf
        val continuation =
            when {
                b in 0xc2..0xdf -> {
                    1
                }

                b == 0xe0 -> {
                    low = 0xa0
                    2
                }

                b == 0xed -> {
                    high = 0x9f
                    2
                }

                b in 0xe1..0xef -> {
                    2
                }

                b == 0xf0 -> {
                    low = 0x90
                    3
                }

                b == 0xf4 -> {
                    high = 0x8f
                    3
                }

                b in 0xf1..0xf3 -> {
                    3
                }

                else -> {
                    return false
                }
            }
        if (i + continuation >= end) return false
        val first = buf[i + 1].toInt() and 0xff
        if (first < low || first > high) return false
        for (k in 2..continuation) {
            if ((buf[i + k].toInt() and 0xc0) != 0x80) return false
        }
        i += continuation + 1
    }
    return true
}

/** Whether the value in [start] until [end] parses as a canonical protobuf message, its own fields only. */
internal fun parsesAsMessage(
    buf: ByteArray,
    start: Int,
    end: Int,
): Boolean {
    var p = start
    while (p < end) {
        val tagLength = canonicalVarintLength(buf, p, end)
        if (tagLength < 0) return false
        val tag = varintValue(buf, p, tagLength)
        if (tag ushr 3 == 0L) return false
        p += tagLength
        p =
            when ((tag and 7).toInt()) {
                0 -> {
                    canonicalVarintLength(buf, p, end).let { if (it < 0) -1 else p + it }
                }

                1 -> {
                    if (end - p >= 8) p + 8 else -1
                }

                5 -> {
                    if (end - p >= 4) p + 4 else -1
                }

                2 -> {
                    val lengthLength = canonicalVarintLength(buf, p, end)
                    val n = if (lengthLength < 0) -1 else varintValue(buf, p, lengthLength)
                    if (n < 0 || n > end - p - lengthLength) -1 else p + lengthLength + n.toInt()
                }

                else -> {
                    -1
                }
            }
        if (p < 0) return false
    }
    return true
}

/**
 * What the sender alone tracks about a slot, to choose its encoding: the decaying costs of up to
 * five candidate encodings, in eighths of a byte, decaying by an eighth per value.
 */
internal class FieldStats(
    /** Whether the slot keeps a shadow table at all; see [FIELD_MAX_SHADOWED]. */
    val shadowed: Boolean,
    stores: Boolean,
) {
    val costs = LongArray(5)

    // A fixed-width slot's decimal exponent, its previous value's decimal integer at it, and how
    // long to skip searching for one.
    var exp = 0
    var expPrev = 0L
    var expPrevOk = false
    var backoff = 0

    /**
     * Maps the hash of a value of the active table to its number: the slot's own table while
     * storing, and the shadow table while literal, where would-be hits decide when storing pays.
     */
    val index: LongIndex? = if (stores) LongIndex() else null
    val shadow = FieldTable()
    var seen = 0
    var hits = 0
    var misses = 0

    /** Counts a value of length [n] under candidate [candidate]. */
    fun update(
        candidate: Int,
        n: Int,
    ) {
        val length = if (n >= 0 && n < (COST_MASK ushr 8)) n.toLong() else COST_MASK ushr 8
        var cost = costs[candidate]
        cost -= cost shr 3
        costs[candidate] = minOf(cost + length * 8, COST_MASK)
    }

    /** The candidate among the first [n] to switch to from [current], if one has been clearly cheaper, else -1. */
    fun switchTo(
        n: Int,
        current: Int,
    ): Int {
        var best = 0
        for (i in 1 until n) if (costs[i] < costs[best]) best = i
        return if (best != current && costs[best] + SWITCH_MARGIN < costs[current]) best else -1
    }

    /** Counts a value of a string, bytes or message slot in [mode] and whether its table had it. */
    fun observe(
        mode: Int,
        hit: Boolean,
    ) {
        if (mode == STORED) {
            if (hit) misses = 0 else misses++
            return
        }
        seen++
        if (hit) hits++
    }
}

/** The tags and kinds of a layout the encoder sent, which tells it whether a message can refer to it. */
internal class FieldLayoutKey(
    val ty: Int,
    val tags: LongArray,
    val kinds: IntArray,
) {
    val hash: Long = hashEntries()

    val size: Int
        get() = tags.size

    private fun hashEntries(): Long {
        var h = 0L
        for (i in tags.indices) h = fieldMix(fieldMix(h, tags[i]), kinds[i].toLong())
        return h
    }
}

/**
 * One direction's field-compression state, from its sender's side. It is not safe for concurrent
 * use.
 */
internal class FieldEncoder {
    val shared = FieldShared()
    val stats = ArrayList<FieldStats>()

    /** Each layout the encoder sent, by position in the layout table. */
    val layoutKeys = arrayOfNulls<FieldLayoutKey>(FIELD_LAYOUTS)

    /** The slots that keep a shadow table. */
    private var shadowed = 0

    /**
     * About how much memory the state holds, in bytes: its slots, layouts and stored values, counted as
     * they come and go, so a sender can reserve what it holds as it grows instead of the most it could
     * ever hold ([FIELD_ENCODER_MEMORY]).
     */
    var held = 0
        private set

    /** Set when encoding failed partway, after which the state no longer matches the receiver's. */
    var broken = false
        private set

    // The parsed message: the fields of each message are contiguous, and a nested message's fields
    // are a range of their own.
    private var nodeCount = 0
    private var nodeTy = IntArray(64)
    private var nodeKind = IntArray(64)
    private var nodeTag = LongArray(64)
    private var nodeValue = LongArray(64)
    private var nodeStart = IntArray(64)
    private var nodeEnd = IntArray(64)
    private var nodeFirst = IntArray(64)
    private var nodeLast = IntArray(64)

    // The range of the fields the last successful parse found, and the value of the last varint read.
    private var parsedFirst = 0
    private var parsedLast = 0
    private var lastVarint = 0L

    // Scratch space.
    private val newKeys = SlotMap()
    private val changeSlots = IntArray(FIELD_MAX_SLOTS)
    private val changeModes = IntArray(FIELD_MAX_SLOTS)
    private var changeCount = 0
    private val updates = ByteSink(64)
    private val layoutBody = ByteSink(64)
    private val out = ByteSink()

    /** Estimates the memory the encoder holds now, roughly; it never exceeds [FIELD_ENCODER_MEMORY]. */
    fun memory(): Int {
        var total = shared.memory()
        for (s in stats) total += s.shadow.memory() + (s.index?.size ?: 0) * 16 + 64
        for (key in layoutKeys) if (key != null) total += key.size * 16 + 24
        return total
    }

    /**
     * Encodes [message] as a FIELD_MESSAGE payload, or returns null when it cannot: the message is not
     * canonical protobuf, has too many fields at its top level, or would introduce more slots or
     * types than are left. The state is then as it was, and the caller sends the message in another
     * frame.
     */
    fun encode(message: ByteArray): ByteArray? {
        if (broken) return null
        nodeCount = 0
        try {
            if (!parse(0, message, 0, message.size, 0) || !fits()) return null
            val first = parsedFirst
            val last = parsedLast
            out.len = 0
            if (!encodeTop(message, first, last)) {
                // Not reached: fits checked every limit. The state may have changed without the
                // receiver seeing it, so the direction sends no more field-compressed messages.
                broken = true
                return null
            }
            return out.toByteArray()
        } catch (_: FieldTooLargeException) {
            // The payload outgrew what a buffer holds, after the state changed.
            broken = true
            return null
        } finally {
            if (nodeTy.size > MAX_RETAINED_NODES) dropNodes()
            if (out.buf.size > MAX_RETAINED_BYTES) out.shrink()
        }
    }

    // -----------------------------------------------------------------------
    // Parsing
    // -----------------------------------------------------------------------

    private fun dropNodes() {
        nodeTy = IntArray(64)
        nodeKind = IntArray(64)
        nodeTag = LongArray(64)
        nodeValue = LongArray(64)
        nodeStart = IntArray(64)
        nodeEnd = IntArray(64)
        nodeFirst = IntArray(64)
        nodeLast = IntArray(64)
    }

    private fun addNode(
        ty: Int,
        kind: Int,
        tag: Long,
        value: Long,
        start: Int,
        end: Int,
    ) {
        if (nodeCount == nodeTy.size) {
            val size = nodeCount * 2
            nodeTy = nodeTy.copyOf(size)
            nodeKind = nodeKind.copyOf(size)
            nodeTag = nodeTag.copyOf(size)
            nodeValue = nodeValue.copyOf(size)
            nodeStart = nodeStart.copyOf(size)
            nodeEnd = nodeEnd.copyOf(size)
            nodeFirst = nodeFirst.copyOf(size)
            nodeLast = nodeLast.copyOf(size)
        }
        val i = nodeCount++
        nodeTy[i] = ty
        nodeKind[i] = kind
        nodeTag[i] = tag
        nodeValue[i] = value
        nodeStart[i] = start
        nodeEnd[i] = end
        nodeFirst[i] = 0
        nodeLast[i] = 0
    }

    /**
     * Reads a varint at [pos] of [buf], which ends at [end], refusing encodings longer than necessary,
     * so writing it back reproduces it. It leaves the value in [lastVarint] and returns the position after
     * it, or returns -1.
     */
    private fun readCanonical(
        buf: ByteArray,
        pos: Int,
        end: Int,
    ): Int {
        val length = canonicalVarintLength(buf, pos, end)
        if (length < 0) return -1
        lastVarint = varintValue(buf, pos, length)
        return pos + length
    }

    /**
     * The kind of a length-delimited field with [tag] in type [ty] (-1 if not introduced yet) and the
     * value in [start] until [end]. A field the type has only as a string or bytes stays one;
     * otherwise text is a string, a value that parses is a message, and anything else is bytes.
     */
    private fun classify(
        ty: Int,
        tag: Long,
        buf: ByteArray,
        start: Int,
        end: Int,
    ): Int {
        var message = false
        var bytes = false
        if (ty >= 0) {
            message = shared.keys.find(ty, KIND_MESSAGE, tag) >= 0
            bytes = shared.keys.find(ty, KIND_BYTES, tag) >= 0
        }
        return when {
            bytes && !message -> KIND_BYTES
            looksLikeText(buf, start, end) -> KIND_BYTES
            message && parsesAsMessage(buf, start, end) -> KIND_MESSAGE
            !bytes && end > start && parsesAsMessage(buf, start, end) -> KIND_MESSAGE
            else -> KIND_BYTES
        }
    }

    private fun littleEndian(
        buf: ByteArray,
        pos: Int,
        width: Int,
    ): Long {
        var x = 0L
        for (i in 0 until width) x = x or ((buf[pos + i].toLong() and 0xff) shl (8 * i))
        return x
    }

    /**
     * Parses the fields of a message of type [ty] (-1 for a type not introduced yet) in [start] until
     * [end] of [buf] into the arrays, and then its nested messages, so each message's fields are
     * contiguous. A value that only looked like a message, or nests too deeply, becomes bytes. The
     * range of the message's fields is left in [parsedFirst] and [parsedLast].
     */
    private fun parse(
        ty: Int,
        buf: ByteArray,
        start: Int,
        end: Int,
        depth: Int,
    ): Boolean {
        val first = nodeCount
        var p = start
        while (p < end) {
            p = parseField(ty, buf, p, end)
            if (p < 0) return false
        }
        val last = nodeCount
        if (last - first > FIELD_MAX_LAYOUT_FIELDS) return false
        for (i in first until last) {
            if (nodeKind[i] != KIND_MESSAGE) continue
            var child = -1
            if (nodeTy[i] >= 0) {
                val slot = shared.keys.find(nodeTy[i], KIND_MESSAGE, nodeTag[i])
                if (slot >= 0) child = shared.at(slot).child
            }
            val mark = nodeCount
            if (depth < FIELD_MAX_DEPTH && parse(child, buf, nodeStart[i], nodeEnd[i], depth + 1)) {
                nodeFirst[i] = parsedFirst
                nodeLast[i] = parsedLast
            } else {
                nodeCount = mark
                nodeKind[i] = KIND_BYTES
            }
        }
        parsedFirst = first
        parsedLast = last
        return true
    }

    /** Parses one field at [pos], before [end], into a node and returns the position after it, or -1. */
    private fun parseField(
        ty: Int,
        buf: ByteArray,
        pos: Int,
        end: Int,
    ): Int {
        var p = readCanonical(buf, pos, end)
        if (p < 0) return -1
        val tag = lastVarint
        if (tag ushr 3 == 0L) return -1
        when ((tag and 7).toInt()) {
            0 -> {
                p = readCanonical(buf, p, end)
                if (p < 0) return -1
                addNode(ty, KIND_VARINT, tag, lastVarint, 0, 0)
                return p
            }

            1 -> {
                if (end - p < 8) return -1
                addNode(ty, KIND_I64, tag, littleEndian(buf, p, 8), 0, 0)
                return p + 8
            }

            5 -> {
                if (end - p < 4) return -1
                addNode(ty, KIND_I32, tag, littleEndian(buf, p, 4), 0, 0)
                return p + 4
            }

            2 -> {
                p = readCanonical(buf, p, end)
                if (p < 0) return -1
                val n = lastVarint
                if (n < 0 || n > end - p) return -1
                val valueEnd = p + n.toInt()
                addNode(ty, classify(ty, tag, buf, p, valueEnd), tag, 0, p, valueEnd)
                return valueEnd
            }

            else -> {
                return -1
            }
        }
    }

    /**
     * Whether encoding the parsed message stays within the limits on slots and types. A field of a
     * type not introduced yet counts as a new slot every time, so the count may be high, never low.
     */
    private fun fits(): Boolean {
        newKeys.clear()
        var slots = 0
        var types = 0
        for (i in 0 until nodeCount) {
            var missing = nodeTy[i] < 0
            if (!missing &&
                shared.keys.find(nodeTy[i], nodeKind[i], nodeTag[i]) < 0 &&
                newKeys.find(nodeTy[i], nodeKind[i], nodeTag[i]) < 0
            ) {
                newKeys.put(nodeTy[i], nodeKind[i], nodeTag[i], 0)
                missing = true
            }
            if (missing) {
                slots++
                if (nodeKind[i] == KIND_MESSAGE) types++
            }
            if (shared.slotCount + slots > FIELD_MAX_SLOTS || shared.types + types > FIELD_MAX_TYPES) return false
        }
        return true
    }

    // -----------------------------------------------------------------------
    // Choosing encodings
    // -----------------------------------------------------------------------

    /** The encoding a slot should switch to before the next message, or -1 for none. */
    private fun proposeMode(
        slot: FieldSlot,
        stats: FieldStats,
    ): Int {
        when (slot.kind) {
            KIND_VARINT -> {
                return stats.switchTo(5, slot.mode)
            }

            KIND_I64, KIND_I32 -> {
                val current = minOf(slot.mode, FIXED_DECIMAL)
                val best = stats.switchTo(3, current).let { if (it < 0) current else it }
                val mode = if (best == FIXED_DECIMAL) FIXED_DECIMAL + stats.exp else best
                return if (mode != slot.mode) mode else -1
            }
        }
        if (slot.mode == LITERAL && stats.seen >= STORE_WINDOW) {
            val store = stats.hits >= STORE_HITS
            stats.seen = 0
            stats.hits = 0
            return if (store) STORED else -1
        }
        if (slot.mode == STORED && stats.misses >= STOP_AFTER && slot.tableFull()) return LITERAL
        return -1
    }

    /**
     * Decides each slot's encoding for the next message, switches the slots that change, and writes
     * their announcements into [updates]: their count, then each slot's number and new encoding.
     */
    private fun announce() {
        updates.len = 0
        changeCount = 0
        for (i in 0 until shared.slotCount) {
            val mode = proposeMode(shared.at(i), stats[i])
            if (mode >= 0) {
                changeSlots[changeCount] = i
                changeModes[changeCount] = mode
                changeCount++
            }
        }
        var kept = 0
        for (c in 0 until changeCount) {
            val slot = changeSlots[c]
            // A slot that switches empties its table.
            val table = shared.at(slot).table?.cost() ?: 0
            if (shared.announce(slot, changeModes[c])) {
                held -= table
                changeSlots[kept] = slot
                changeModes[kept] = changeModes[c]
                kept++
            }
        }
        changeCount = kept
        for (c in 0 until changeCount) {
            if (kindStores(shared.at(changeSlots[c]).kind)) {
                // Both sides start a storing slot from an empty table.
                val s = stats[changeSlots[c]]
                held -= s.shadow.cost()
                s.index?.clear()
                s.shadow.clear()
                s.seen = 0
                s.hits = 0
                s.misses = 0
            }
        }
        if (changeCount == 0) return
        updates.varint(changeCount.toLong())
        for (c in 0 until changeCount) {
            updates.varint(changeSlots[c].toLong())
            updates.byte(changeModes[c])
        }
    }

    // -----------------------------------------------------------------------
    // Layouts
    // -----------------------------------------------------------------------

    /** The slot of [tag] with [kind] in type [ty], introduced if new, with its sender statistics; -1 if the limits do not allow it. */
    private fun slot(
        ty: Int,
        tag: Long,
        kind: Int,
    ): Int {
        val slot = shared.slot(ty, tag, kind)
        if (slot < 0) return -1
        while (stats.size < shared.slotCount) {
            val shadow = kindStores(kind) && shadowed < FIELD_MAX_SHADOWED
            if (shadow) shadowed++
            stats.add(FieldStats(shadow, kindStores(kind)))
            held += FIELD_SLOT_COST
        }
        return slot
    }

    /** The position of the layout the encoder sent for the fields [first] until [last] of type [ty], if it still holds it, else -1. */
    private fun lookupLayout(
        ty: Int,
        first: Int,
        last: Int,
    ): Int {
        val n = last - first
        var h = 0L
        for (i in first until last) h = fieldMix(fieldMix(h, nodeTag[i]), nodeKind[i].toLong())
        for (pos in 0 until shared.layoutCount) {
            val key = layoutKeys[pos] ?: continue
            if (key.ty != ty || key.hash != h || key.size != n) continue
            var same = true
            for (i in 0 until n) {
                if (key.tags[i] != nodeTag[first + i] || key.kinds[i] != nodeKind[first + i]) {
                    same = false
                    break
                }
            }
            if (same) return pos
        }
        return -1
    }

    /** Appends the body of a new layout of the fields [first] until [last]: a count, then each field's tag and, for length-delimited fields, kind. */
    private fun appendLayout(
        dst: ByteSink,
        first: Int,
        last: Int,
    ) {
        dst.varint((last - first).toLong())
        for (i in first until last) {
            dst.varint(nodeTag[i])
            when (nodeKind[i]) {
                KIND_BYTES -> dst.byte(0)
                KIND_MESSAGE -> dst.byte(1)
            }
        }
    }

    /**
     * Makes the new layout of the fields [first] until [last] of type [ty] the encoder's own: its slots
     * are introduced and it takes the next position of the layout table, like the receiver does when
     * it reads the layout. Returns null if the limits do not allow it.
     */
    private fun introduce(
        ty: Int,
        first: Int,
        last: Int,
    ): FieldLayout? {
        val n = last - first
        val tags = LongArray(n) { nodeTag[first + it] }
        val kinds = IntArray(n) { nodeKind[first + it] }
        val slots = IntArray(n)
        val encodedTags = Array(n) { ByteArray(0) }
        for (i in 0 until n) {
            slots[i] = slot(ty, tags[i], kinds[i])
            if (slots[i] < 0) return null
            val tag = ByteSink(10)
            tag.varint(tags[i])
            encodedTags[i] = tag.toByteArray()
        }
        val pos = shared.nextLayout
        layoutKeys[pos]?.let { old -> held -= FIELD_LAYOUT_COST + old.size * FIELD_LAYOUT_FIELD_COST }
        held += FIELD_LAYOUT_COST + n * FIELD_LAYOUT_FIELD_COST
        val layout = FieldLayout(ty, encodedTags, slots)
        shared.pushLayout(layout)
        layoutKeys[pos] = FieldLayoutKey(ty, tags, kinds)
        return layout
    }

    // -----------------------------------------------------------------------
    // Encoding
    // -----------------------------------------------------------------------

    /**
     * Encodes the direction's message, the fields [first] until [last]. The receiver reads the layout,
     * which may introduce slots, before the announcements, so the encoder introduces them in that
     * order too: an announcement that changes how many slots store would otherwise change the
     * encoding a new slot starts with on one side only.
     */
    private fun encodeTop(
        buf: ByteArray,
        first: Int,
        last: Int,
    ): Boolean {
        var reference = 0L
        layoutBody.len = 0
        val pos = lookupLayout(0, first, last)
        val layout: FieldLayout
        if (pos >= 0) {
            reference = pos + 1L
            layout = checkNotNull(shared.layouts[pos])
        } else {
            appendLayout(layoutBody, first, last)
            layout = introduce(0, first, last) ?: return false
        }
        announce()
        var flag = reference shl 1
        if (updates.len > 0) flag = flag or 1
        out.varint(flag)
        out.bytes(layoutBody)
        out.bytes(updates)
        return encodeFields(layout, buf, first, last)
    }

    /** Encodes a nested message of type [ty], the fields [first] until [last]. */
    private fun encodeNested(
        ty: Int,
        buf: ByteArray,
        first: Int,
        last: Int,
    ): Boolean {
        val pos = lookupLayout(ty, first, last)
        val layout: FieldLayout
        if (pos >= 0) {
            out.varint(pos + 1L)
            layout = checkNotNull(shared.layouts[pos])
        } else {
            out.varint(0)
            appendLayout(out, first, last)
            layout = introduce(ty, first, last) ?: return false
        }
        return encodeFields(layout, buf, first, last)
    }

    private fun encodeFields(
        layout: FieldLayout,
        buf: ByteArray,
        first: Int,
        last: Int,
    ): Boolean {
        if (layout.count != last - first) return false
        for (i in 0 until layout.count) {
            if (!encodeField(layout.slots[i], first + i, buf)) return false
        }
        return true
    }

    private fun encodeField(
        slot: Int,
        node: Int,
        buf: ByteArray,
    ): Boolean {
        val s = shared.at(slot)
        val stats = stats[slot]
        when (s.kind) {
            KIND_VARINT -> {
                encodeVarint(s, stats, nodeValue[node])
                return true
            }

            KIND_I64, KIND_I32 -> {
                encodeFixed(s, stats, kindWidth(s.kind), nodeValue[node])
                return true
            }
        }
        val start = nodeStart[node]
        val length = nodeEnd[node] - start
        val limit = if (s.kind == KIND_MESSAGE) FIELD_MAX_STORED_MESSAGE else FIELD_MAX_STORED_BYTES
        val hashed = length <= limit
        val hash = if (hashed) hashFieldBytes(buf, start, length) else 0L
        val mode = s.mode
        val table = if (mode == STORED) checkNotNull(s.table) else stats.shadow
        var age = 0L
        var hit = false
        val index = checkNotNull(stats.index)
        if (hashed) {
            val number = index[hash]
            if (number >= 0) {
                val a = table.age(number)
                val stored = if (a >= 0) table.get(a) else null
                if (stored != null && rangeEquals(buf, start, length, stored)) {
                    age = a
                    hit = true
                }
            }
        }
        stats.observe(mode, hit)
        when {
            s.kind == KIND_BYTES && mode == STORED && hit -> {
                out.varint(age shl 1)
            }

            s.kind == KIND_BYTES && mode == STORED -> {
                out.varint((length.toLong() shl 1) or 1)
                out.bytes(buf, start, length)
            }

            s.kind == KIND_BYTES -> {
                out.varint(length.toLong())
                out.bytes(buf, start, length)
            }

            mode == STORED && hit -> {
                out.varint(age + 1)
            }

            else -> {
                if (mode == STORED) out.byte(0)
                if (!encodeNested(s.child, buf, nodeFirst[node], nodeLast[node])) return false
            }
        }
        if (hashed && !hit) remember(slot, mode == STORED, buf, start, length, hash)
        return true
    }

    /** Stores a value, which hashes to [hash], in the slot's table while it stores, or in its shadow table while it is literal, and indexes it. */
    private fun remember(
        slot: Int,
        stored: Boolean,
        buf: ByteArray,
        start: Int,
        length: Int,
        hash: Long,
    ) {
        val stats = stats[slot]
        if (!stored && !stats.shadowed) return
        val index = checkNotNull(stats.index)
        val table = if (stored) checkNotNull(shared.at(slot).table) else stats.shadow
        val number = table.inserted
        if (stored) {
            table.push(buf, start, length, index)
        } else {
            table.push(buf, start, length, index, FIELD_SHADOW_ENTRIES, FIELD_SHADOW_BYTES)
        }
        held += length + FIELD_ENTRY_COST - table.droppedBytes - table.dropped * FIELD_ENTRY_COST
        index[hash] = number
    }

    private fun encodeVarint(
        s: FieldSlot,
        stats: FieldStats,
        v: Long,
    ) {
        val d = v - s.prev
        val zd = unzigzag(v) - unzigzag(s.prev)
        val c1 = zigzag(d)
        val c2 = zigzag(d - s.delta)
        val c3 = zigzag(zd)
        val c4 = zigzag(zd - s.zigzagDelta)
        out.varint(
            when (s.mode) {
                INT_RAW -> v
                INT_DELTA -> c1
                INT_DELTA2 -> c2
                INT_ZIGZAG -> c3
                else -> c4
            },
        )
        stats.update(0, varintSize(v))
        stats.update(1, varintSize(c1))
        stats.update(2, varintSize(c2))
        stats.update(3, varintSize(c3))
        stats.update(4, varintSize(c4))
        s.prev = v
        s.delta = d
        s.zigzagDelta = zd
    }

    /** Writes a double's or float's bits in the slot's encoding, and updates the sender's view. */
    private fun encodeFixed(
        s: FieldSlot,
        stats: FieldStats,
        width: Int,
        value: Long,
    ) {
        val x = value xor s.prev
        // The XOR encoding of x: the control byte (leading zero bytes in the high nibble, trailing
        // ones in the low) and how many bytes follow it.
        val control: Int
        val mid: Int
        if (x == 0L) {
            control = if (width == 8) 0x80 else 0x40
            mid = 0
        } else {
            val lead = maxOf(java.lang.Long.numberOfLeadingZeros(x) / 8 - (8 - width), 0)
            val trail = java.lang.Long.numberOfTrailingZeros(x) / 8
            control = lead shl 4 or trail
            mid = maxOf(width - lead - trail, 0)
        }
        when (s.mode) {
            FIXED_RAW -> {
                out.littleEndian(value, width)
            }

            FIXED_XOR -> {
                out.byte(control)
                val shifted = x ushr ((control and 15) * 8)
                for (i in mid - 1 downTo 0) out.byte((shifted ushr (8 * i)).toInt())
            }

            else -> {
                val n = exactDecimal(width, value, s.mode - FIXED_DECIMAL)
                if (n != NOT_DECIMAL) {
                    out.varint(zigzag(n - s.prevN) shl 1)
                    s.prevN = n
                } else {
                    out.byte(1)
                    out.littleEndian(value, width)
                }
            }
        }
        // The sender's view: the decimal candidate at its own exponent.
        val n = exactDecimal(width, value, stats.exp)
        val exact = n != NOT_DECIMAL
        var decimalLength = width + 1
        if (exact) {
            val prev = if (stats.expPrevOk) stats.expPrev else 0L
            decimalLength = varintSize(zigzag(n - prev) shl 1)
        }
        stats.update(0, width)
        stats.update(1, mid + 1)
        stats.update(2, decimalLength)
        stats.expPrev = if (exact) n else 0L
        stats.expPrevOk = exact
        if (!exact) {
            if (stats.backoff > 0) {
                stats.backoff--
            } else {
                var found = false
                for (exp in 0..FIELD_MAX_EXP) {
                    val candidate = exactDecimal(width, value, exp)
                    if (candidate != NOT_DECIMAL) {
                        stats.exp = exp
                        stats.expPrev = candidate
                        stats.expPrevOk = true
                        found = true
                        break
                    }
                }
                if (!found) stats.backoff = EXP_BACKOFF
            }
        }
        s.prev = value
    }
}
