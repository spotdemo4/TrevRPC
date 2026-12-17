// The sender of field compression: how a direction chooses its slots' encodings, and encodes a
// message as a FIELD_MESSAGE payload. None of it is part of the format (see FieldCompression.swift),
// but every runtime makes the same choices, so that all clients compress alike; the constants and
// heuristics follow the Go and Rust runtimes.

/// Sender limits, not part of the format.
enum FieldSenderLimits {
    /// The string, bytes and message slots whose would-be hits the sender tracks while they are
    /// literal, in shadow tables of its own; slots beyond them only store while they start out
    /// storing.
    static let maxShadowed = 32
    /// How many values and bytes a shadow table keeps: enough to see whether a slot's values repeat,
    /// which is all a shadow table is for.
    static let shadowEntries = 32
    static let shadowBytes = 1024
    /// How much cheaper, in the units of `FieldCostEstimate`, a candidate must have been than a slot's
    /// encoding before the sender switches to it: about half a byte per value.
    static let switchMargin: UInt64 = 32
    /// A string, bytes or message slot starts storing again once this many of a window of its values
    /// would have been found in its table.
    static let storeWindow: UInt32 = 8
    static let storeHits: UInt32 = 2
    /// How many values in a row a storing slot whose table is full may miss it before it stops. While
    /// the table has room, misses only fill it.
    static let stopAfter: UInt32 = 32
    /// How many values a fixed-width slot skips looking for a decimal exponent after a search
    /// failed.
    static let expBackoff: UInt8 = 16
}

/// The most memory a direction's `FieldEncoder` can hold, in bytes: what the receiver holds, its
/// shadow tables and indexes, and its own view of the layouts and slots. Senders do not reserve it:
/// they reserve what the encoder's state holds, which `FieldEncoder.held` counts and stays below
/// this.
let fieldEncoderMemory =
    fieldDecoderMemory + FieldSenderLimits.maxShadowed
    * (FieldSenderLimits.shadowBytes + FieldSenderLimits.shadowEntries * 64)
    + FieldLimits.maxStoring * FieldLimits.maxTableEntries * 32
    + FieldLimits.layouts * FieldLimits.maxLayoutFields * 24 + FieldLimits.maxSlots * 96

// MARK: Hashing

private let fieldMixConstant = 0x517c_c1b7_2722_0a95 as UInt64

/// A hash of `value`, seeded per process.
func hashFieldBytes(_ value: ArraySlice<UInt8>) -> Int {
    var hasher = Hasher()
    value.withUnsafeBytes { hasher.combine(bytes: $0) }
    return hasher.finalize()
}

/// Mixes `x` into the hash `h`.
@inline(__always)
private func fieldMix(_ h: UInt64, _ x: UInt64) -> UInt64 {
    ((h &<< 5 | h >> 59) ^ x) &* fieldMixConstant
}

private func hashFieldEntries<C: Collection>(_ entries: C) -> UInt64 where C.Element == FieldEntry {
    var h: UInt64 = 0
    for entry in entries {
        h = fieldMix(fieldMix(h, entry.tag), UInt64(entry.kind.rawValue))
    }
    return h
}

// MARK: Text and messages

/// Whether `value` reads as text: valid UTF-8 without control characters. Such a value is sent as a
/// string even when it also parses as a message.
func fieldLooksLikeText(_ buffer: [UInt8], _ range: Range<Int>) -> Bool {
    guard !range.isEmpty else { return false }
    var i = range.lowerBound
    let end = range.upperBound
    while i < end {
        let b = buffer[i]
        if b < 0x80 {
            if b < 0x20 || b == 0x7F { return false }
            i += 1
            continue
        }
        // A multi-byte sequence, as UTF-8 writes it: no overlong forms, surrogates or values past
        // U+10FFFF.
        let length: Int
        var low: UInt8 = 0x80
        var high: UInt8 = 0xBF
        switch b {
        case 0xC2...0xDF: length = 2
        case 0xE0:
            length = 3
            low = 0xA0
        case 0xE1...0xEC, 0xEE...0xEF: length = 3
        case 0xED:
            length = 3
            high = 0x9F
        case 0xF0:
            length = 4
            low = 0x90
        case 0xF1...0xF3: length = 4
        case 0xF4:
            length = 4
            high = 0x8F
        default: return false
        }
        guard end - i >= length, buffer[i + 1] >= low, buffer[i + 1] <= high else { return false }
        for k in 2..<length {
            guard buffer[i + k] & 0xC0 == 0x80 else { return false }
        }
        i += length
    }
    return true
}

/// Whether the bytes of `range` parse as a canonical protobuf message, its own fields only.
func fieldParsesAsMessage(_ buffer: [UInt8], _ range: Range<Int>) -> Bool {
    var position = range.lowerBound
    let end = range.upperBound
    while position < end {
        guard let tag = ProtoVarint.readMinimal(buffer, at: &position, end: end), tag >> 3 != 0 else { return false }
        switch tag & 7 {
        case 0:
            guard ProtoVarint.readMinimal(buffer, at: &position, end: end) != nil else { return false }
        case 1:
            guard end - position >= 8 else { return false }
            position += 8
        case 5:
            guard end - position >= 4 else { return false }
            position += 4
        case 2:
            guard let length = ProtoVarint.readMinimal(buffer, at: &position, end: end),
                length <= UInt64(end - position)
            else { return false }
            position += Int(length)
        default:
            return false
        }
    }
    return true
}

// MARK: Costs and statistics

/// The decaying costs of up to five candidate encodings, in eighths of a byte, decaying by an eighth
/// per value.
struct FieldCostEstimate {
    private var costs: [UInt32] = [0, 0, 0, 0, 0]

    /// Counts a value that candidate `index` would have written in `length` bytes.
    mutating func update(_ index: Int, length: Int) {
        let bound = Int(UInt32.max >> 8)
        let length = UInt32(length >= 0 && length < bound ? length : bound)
        var cost = costs[index]
        cost -= cost >> 3
        costs[index] = UInt32(min(UInt64(cost) + UInt64(length) * 8, UInt64(UInt32.max)))
    }

    /// The candidate among the first `n` to switch to from `current`, if one has been clearly
    /// cheaper.
    func switchTo(_ n: Int, current: Int) -> Int? {
        var best = 0
        for i in 1..<n where costs[i] < costs[best] {
            best = i
        }
        if best != current && UInt64(costs[best]) + FieldSenderLimits.switchMargin < UInt64(costs[current]) {
            return best
        }
        return nil
    }
}

/// What the sender alone tracks about a slot, to choose its encoding.
final class FieldStats {
    var costs = FieldCostEstimate()
    /// A fixed-width slot's decimal exponent, its previous value's decimal integer at it, and how long
    /// to skip searching for one.
    var exp: UInt8 = 0
    var expPrev: Int64 = 0
    var expPrevOK = false
    var backoff: UInt8 = 0
    /// Maps the hash of a value of the active table to its number: the slot's own table while
    /// storing, and the shadow table while literal, where would-be hits decide when storing pays.
    var index: [Int: UInt64] = [:]
    let shadow: FieldTable?
    /// Whether the slot keeps a shadow table at all; see `FieldSenderLimits.maxShadowed`.
    let shadowed: Bool
    var seen: UInt32 = 0
    var hits: UInt32 = 0
    var misses: UInt32 = 0

    init(kind: FieldKind, shadowed: Bool) {
        self.shadowed = shadowed
        shadow = kind.stores ? FieldTable() : nil
    }

    /// Counts a value of a string, bytes or message slot and whether its table had it.
    func observe(mode: UInt8, hit: Bool) {
        if mode == FieldMode.stored {
            misses = hit ? 0 : misses + 1
            return
        }
        seen += 1
        if hit { hits += 1 }
    }
}

private struct FieldLayoutKey: Hashable {
    var type: Int
    var hash: UInt64
}

private struct FieldModeChange {
    var slot: Int
    var mode: UInt8
}

/// A field of the message being encoded: its type, tag and kind, its varint or fixed value or its
/// bytes' span, and for a nested message the range of its own fields.
private struct FieldNode {
    /// The type of the message the field is in, or -1 for one not introduced yet.
    var type: Int
    var kind: FieldKind
    var tag: UInt64
    var value: UInt64 = 0
    /// A length-delimited field's value in the message.
    var start = 0
    var end = 0
    /// The nodes of a nested message's fields.
    var first = 0
    var last = 0
}

// MARK: Encoding

/// One direction's field-compression state, from its sender's side. It is not safe for concurrent
/// use.
final class FieldEncoder {
    private(set) var shared = FieldShared()
    private(set) var stats: [FieldStats] = []
    /// Finds a layout the encoder sent, by type and the hash of its tags and kinds; `layoutKeys` holds
    /// each layout's tags and kinds, to confirm a hash match.
    private var layoutIndex: [FieldLayoutKey: Int] = [:]
    private(set) var layoutKeys: [[FieldEntry]] = []
    private var nodes: [FieldNode] = []
    /// How many slots keep a shadow table.
    private var shadowed = 0
    /// About how much memory the state holds, in bytes: its slots, layouts and stored values,
    /// counted as they come and go, so a sender can reserve what it holds as it grows instead of the
    /// most it could ever hold (`fieldEncoderMemory`).
    private(set) var held = 0
    /// Set when encoding failed partway, after which the state no longer matches the receiver's.
    private(set) var broken = false

    // Scratch space.
    private var newKeys: Set<FieldKey> = []
    private var changes: [FieldModeChange] = []
    private var updates: [UInt8] = []
    private var layoutBody: [UInt8] = []

    init() {}

    /// An estimate of the memory the encoder holds now, roughly; it never exceeds
    /// `fieldEncoderMemory`.
    var memory: Int {
        var total = shared.memory
        for stats in stats {
            total += (stats.shadow?.memory ?? 0) + stats.index.count * 16 + 64
        }
        for key in layoutKeys {
            total += key.count * 16 + 24
        }
        return total
    }

    /// Encodes `message` as a FIELD_MESSAGE payload appended to `out`, or leaves `out` unchanged and
    /// returns false when it cannot: the message is not canonical protobuf, has too many fields at
    /// its top level, or would introduce more slots or types than are left. The caller then sends it
    /// in another frame.
    func encode(_ message: [UInt8], into out: inout [UInt8]) -> Bool {
        if broken { return false }
        nodes.removeAll(keepingCapacity: true)
        guard let (first, last) = parse(0, message, 0, message.count, depth: 0), fits() else { return false }
        let start = out.count
        if !encodeTop(message, first, last, &out) {
            // Not reached: `fits` checked every limit. The state may have changed without the
            // receiver seeing it, so the direction sends no more field-compressed messages.
            broken = true
            out.removeSubrange(start...)
            return false
        }
        return true
    }

    /// Whether encoding the parsed message stays within the limits on slots and types. A field of a
    /// type not introduced yet counts as a new slot every time, so the count may be high, never low.
    private func fits() -> Bool {
        newKeys.removeAll(keepingCapacity: true)
        var slots = 0
        var types = 0
        for node in nodes {
            var missing = node.type < 0
            if !missing {
                let key = FieldKey(type: node.type, kind: node.kind, tag: node.tag)
                if shared.keys[key] == nil && newKeys.insert(key).inserted {
                    missing = true
                }
            }
            if missing {
                slots += 1
                if node.kind == .message { types += 1 }
            }
        }
        return shared.slots.count + slots <= FieldLimits.maxSlots && shared.types + types <= FieldLimits.maxTypes
    }

    /// The kind of a length-delimited field `tag` of type `type` (-1 if not introduced yet) with the
    /// value in `range`. A field the type has only as a string or bytes stays one; otherwise text is
    /// a string, a value that parses is a message, and anything else is bytes.
    private func classify(_ type: Int, _ tag: UInt64, _ buffer: [UInt8], _ range: Range<Int>) -> FieldKind {
        var message = false
        var bytes = false
        if type >= 0 {
            message = shared.keys[FieldKey(type: type, kind: .message, tag: tag)] != nil
            bytes = shared.keys[FieldKey(type: type, kind: .bytes, tag: tag)] != nil
        }
        if bytes && !message { return .bytes }
        if fieldLooksLikeText(buffer, range) { return .bytes }
        if message && fieldParsesAsMessage(buffer, range) { return .message }
        if !bytes && !range.isEmpty && fieldParsesAsMessage(buffer, range) { return .message }
        return .bytes
    }

    /// Parses the fields of a message of type `type` (-1 for a type not introduced yet) in
    /// `buffer[start..<end]` into the arena, and then its nested messages, so each message's fields
    /// are contiguous. A value that only looked like a message, or nests too deeply, becomes bytes.
    private func parse(_ type: Int, _ buffer: [UInt8], _ start: Int, _ end: Int, depth: Int) -> (first: Int, last: Int)?
    {
        let first = nodes.count
        var position = start
        while position < end {
            guard let node = parseField(type, buffer, &position, end) else { return nil }
            nodes.append(node)
        }
        let last = nodes.count
        guard last - first <= FieldLimits.maxLayoutFields else { return nil }
        for i in first..<last where nodes[i].kind == .message {
            var child = -1
            if nodes[i].type >= 0,
                let slot = shared.keys[FieldKey(type: nodes[i].type, kind: .message, tag: nodes[i].tag)]
            {
                child = shared.slots[slot].child
            }
            let mark = nodes.count
            var parsed: (first: Int, last: Int)?
            if depth < FieldLimits.maxDepth {
                parsed = parse(child, buffer, nodes[i].start, nodes[i].end, depth: depth + 1)
            }
            if let parsed {
                nodes[i].first = parsed.first
                nodes[i].last = parsed.last
            } else {
                nodes.removeSubrange(mark...)
                nodes[i].kind = .bytes
            }
        }
        return (first, last)
    }

    /// Parses one field at `position`, in a message that ends at `end`.
    private func parseField(_ type: Int, _ buffer: [UInt8], _ position: inout Int, _ end: Int) -> FieldNode? {
        guard let tag = ProtoVarint.readMinimal(buffer, at: &position, end: end), tag >> 3 != 0 else { return nil }
        var node = FieldNode(type: type, kind: .varint, tag: tag)
        switch tag & 7 {
        case 0:
            guard let value = ProtoVarint.readMinimal(buffer, at: &position, end: end) else { return nil }
            node.value = value
        case 1:
            node.kind = .i64
            guard end - position >= 8 else { return nil }
            node.value = fieldLoadLE(buffer, position, width: 8)
            position += 8
        case 5:
            node.kind = .i32
            guard end - position >= 4 else { return nil }
            node.value = fieldLoadLE(buffer, position, width: 4)
            position += 4
        case 2:
            guard let length = ProtoVarint.readMinimal(buffer, at: &position, end: end),
                length <= UInt64(end - position)
            else { return nil }
            node.start = position
            node.end = position + Int(length)
            position = node.end
            node.kind = classify(type, tag, buffer, node.start..<node.end)
        default:
            return nil
        }
        return node
    }

    // MARK: Choosing encodings

    /// The encoding a slot should switch to before the next message, if any.
    private func proposeMode(_ slot: FieldSlot, _ stats: FieldStats) -> UInt8? {
        switch slot.kind {
        case .varint:
            guard let mode = stats.costs.switchTo(5, current: Int(slot.mode)) else { return nil }
            return UInt8(mode)
        case .i64, .i32:
            let current = Int(min(slot.mode, FieldMode.decimal))
            let best = stats.costs.switchTo(3, current: current) ?? current
            let mode = best == Int(FieldMode.decimal) ? FieldMode.decimal + stats.exp : UInt8(best)
            return mode != slot.mode ? mode : nil
        case .bytes, .message:
            if slot.mode == FieldMode.literal && stats.seen >= FieldSenderLimits.storeWindow {
                let store = stats.hits >= FieldSenderLimits.storeHits
                stats.seen = 0
                stats.hits = 0
                return store ? FieldMode.stored : nil
            }
            let longest = slot.kind == .message ? FieldLimits.maxStoredMessage : FieldLimits.maxStoredBytes
            if slot.mode == FieldMode.stored && stats.misses >= FieldSenderLimits.stopAfter
                && slot.table?.isFull(longest: longest) == true
            {
                return FieldMode.literal
            }
            return nil
        }
    }

    /// Decides each slot's encoding for the next message, switches the slots that change, and writes
    /// their announcements into `updates`: their count, then each slot's number and new encoding.
    private func announce() {
        updates.removeAll(keepingCapacity: true)
        changes.removeAll(keepingCapacity: true)
        for i in 0..<shared.slots.count {
            if let mode = proposeMode(shared.slots[i], stats[i]) {
                changes.append(FieldModeChange(slot: i, mode: mode))
            }
        }
        var kept = 0
        for i in 0..<changes.count {
            let change = changes[i]
            // A slot that switches empties its table.
            let table = shared.slots[change.slot].table?.cost ?? 0
            if shared.announce(slot: change.slot, mode: change.mode) {
                held -= table
                changes[kept] = change
                kept += 1
            }
        }
        changes.removeSubrange(kept...)
        for change in changes where shared.slots[change.slot].kind.stores {
            // Both sides start a storing slot from an empty table.
            let stats = self.stats[change.slot]
            held -= stats.shadow?.cost ?? 0
            stats.index.removeAll(keepingCapacity: true)
            stats.shadow?.clear()
            stats.seen = 0
            stats.hits = 0
            stats.misses = 0
        }
        guard !changes.isEmpty else { return }
        ProtoVarint.append(UInt64(changes.count), to: &updates)
        for change in changes {
            ProtoVarint.append(UInt64(change.slot), to: &updates)
            updates.append(change.mode)
        }
    }

    // MARK: Layouts

    /// The slot of `tag` with `kind` in type `type`, introduced if new, with its sender statistics.
    private func slot(_ type: Int, _ tag: UInt64, _ kind: FieldKind) -> Int? {
        guard let slot = shared.slot(type, tag, kind) else { return nil }
        while stats.count < shared.slots.count {
            let shadow = kind.stores && shadowed < FieldSenderLimits.maxShadowed
            if shadow { shadowed += 1 }
            stats.append(FieldStats(kind: kind, shadowed: shadow))
            held += FieldCosts.slot
        }
        return slot
    }

    /// The position of the layout the encoder sent for the fields `nodes[first..<last]` of type
    /// `type`, if it still holds it.
    private func lookupLayout(_ type: Int, _ first: Int, _ last: Int) -> Int? {
        var hash: UInt64 = 0
        for i in first..<last {
            hash = fieldMix(fieldMix(hash, nodes[i].tag), UInt64(nodes[i].kind.rawValue))
        }
        guard let position = layoutIndex[FieldLayoutKey(type: type, hash: hash)], position < layoutKeys.count else {
            return nil
        }
        let key = layoutKeys[position]
        guard key.count == last - first else { return nil }
        for i in 0..<key.count where key[i].tag != nodes[first + i].tag || key[i].kind != nodes[first + i].kind {
            return nil
        }
        return position
    }

    /// Appends the body of a new layout of the fields `nodes[first..<last]`: a count, then each
    /// field's tag and, for length-delimited fields, kind.
    private func appendLayout(_ out: inout [UInt8], _ first: Int, _ last: Int) {
        ProtoVarint.append(UInt64(last - first), to: &out)
        for i in first..<last {
            ProtoVarint.append(nodes[i].tag, to: &out)
            switch nodes[i].kind {
            case .bytes: out.append(0)
            case .message: out.append(1)
            default: break
            }
        }
    }

    /// Makes the new layout of the fields `nodes[first..<last]` of type `type` the encoder's own: its
    /// slots are introduced and it takes the next position of the layout table, like the receiver
    /// does when it reads the layout.
    private func introduce(_ type: Int, _ first: Int, _ last: Int) -> FieldLayout? {
        var key: [FieldEntry] = []
        var steps: [FieldStep] = []
        key.reserveCapacity(last - first)
        steps.reserveCapacity(last - first)
        for i in first..<last {
            key.append(FieldEntry(tag: nodes[i].tag, kind: nodes[i].kind))
            guard let slot = slot(type, nodes[i].tag, nodes[i].kind) else { return nil }
            steps.append(FieldStep(tag: nodes[i].tag, slot: slot))
        }
        let position = shared.nextLayout
        if position < layoutKeys.count && position < shared.layouts.count {
            let old = layoutKeys[position]
            held -= FieldCosts.layout + old.count * FieldCosts.layoutField
            let oldKey = FieldLayoutKey(type: shared.layouts[position].type, hash: hashFieldEntries(old))
            if layoutIndex[oldKey] == position { layoutIndex[oldKey] = nil }
        }
        held += FieldCosts.layout + key.count * FieldCosts.layoutField
        let layout = FieldLayout(type: type, steps: steps)
        shared.pushLayout(layout)
        if position < layoutKeys.count {
            layoutKeys[position] = key
        } else {
            layoutKeys.append(key)
        }
        layoutIndex[FieldLayoutKey(type: type, hash: hashFieldEntries(key))] = position
        return layout
    }

    // MARK: Writing

    /// Encodes the direction's message, `nodes[first..<last]`. The receiver reads the layout, which
    /// may introduce slots, before the announcements, so the encoder introduces them in that order
    /// too: an announcement that changes how many slots store would otherwise change the encoding a
    /// new slot starts with on one side only.
    private func encodeTop(_ buffer: [UInt8], _ first: Int, _ last: Int, _ out: inout [UInt8]) -> Bool {
        var reference: UInt64 = 0
        let layout: FieldLayout
        layoutBody.removeAll(keepingCapacity: true)
        if let position = lookupLayout(0, first, last) {
            reference = UInt64(position) + 1
            layout = shared.layouts[position]
        } else {
            appendLayout(&layoutBody, first, last)
            guard let introduced = introduce(0, first, last) else { return false }
            layout = introduced
        }
        announce()
        var flag = reference << 1
        if !updates.isEmpty { flag |= 1 }
        ProtoVarint.append(flag, to: &out)
        out.append(contentsOf: layoutBody)
        out.append(contentsOf: updates)
        return encodeFields(layout, buffer, first, last, &out)
    }

    /// Encodes a nested message of type `type`, `nodes[first..<last]`.
    private func encodeNested(_ type: Int, _ buffer: [UInt8], _ first: Int, _ last: Int, _ out: inout [UInt8]) -> Bool {
        let layout: FieldLayout
        if let position = lookupLayout(type, first, last) {
            ProtoVarint.append(UInt64(position) + 1, to: &out)
            layout = shared.layouts[position]
        } else {
            out.append(0)
            appendLayout(&out, first, last)
            guard let introduced = introduce(type, first, last) else { return false }
            layout = introduced
        }
        return encodeFields(layout, buffer, first, last, &out)
    }

    private func encodeFields(_ layout: FieldLayout, _ buffer: [UInt8], _ first: Int, _ last: Int, _ out: inout [UInt8])
        -> Bool
    {
        guard layout.steps.count == last - first else { return false }
        for i in 0..<layout.steps.count {
            guard encodeField(layout.steps[i].slot, nodes[first + i], buffer, &out) else { return false }
        }
        return true
    }

    private func encodeField(_ slot: Int, _ node: FieldNode, _ buffer: [UInt8], _ out: inout [UInt8]) -> Bool {
        let kind = shared.slots[slot].kind
        let stats = self.stats[slot]
        switch kind {
        case .varint:
            let v = node.value
            let prev = shared.slots[slot].prev
            let delta = v &- prev
            let zigzagDelta = fieldUnzigzag(v) &- fieldUnzigzag(prev)
            let codes = (
                v, fieldZigzag(delta), fieldZigzag(delta &- shared.slots[slot].delta), fieldZigzag(zigzagDelta),
                fieldZigzag(zigzagDelta &- shared.slots[slot].zigzagDelta)
            )
            switch shared.slots[slot].mode {
            case FieldMode.raw: ProtoVarint.append(codes.0, to: &out)
            case FieldMode.delta: ProtoVarint.append(codes.1, to: &out)
            case FieldMode.delta2: ProtoVarint.append(codes.2, to: &out)
            case FieldMode.zigzagDelta: ProtoVarint.append(codes.3, to: &out)
            default: ProtoVarint.append(codes.4, to: &out)
            }
            stats.costs.update(0, length: ProtoVarint.size(codes.0))
            stats.costs.update(1, length: ProtoVarint.size(codes.1))
            stats.costs.update(2, length: ProtoVarint.size(codes.2))
            stats.costs.update(3, length: ProtoVarint.size(codes.3))
            stats.costs.update(4, length: ProtoVarint.size(codes.4))
            shared.slots[slot].prev = v
            shared.slots[slot].delta = delta
            shared.slots[slot].zigzagDelta = zigzagDelta
            return true
        case .i64, .i32:
            encodeFixed(slot, stats, node.value, &out)
            return true
        case .bytes, .message:
            break
        }
        let mode = shared.slots[slot].mode
        let child = shared.slots[slot].child
        let limit = kind == .message ? FieldLimits.maxStoredMessage : FieldLimits.maxStoredBytes
        let length = node.end - node.start
        let value = buffer[node.start..<node.end]
        let hashed = length <= limit
        let hash = hashed ? hashFieldBytes(value) : 0
        let table = mode == FieldMode.stored ? shared.slots[slot].table! : stats.shadow!
        var age: UInt64 = 0
        var hit = false
        if hashed, let number = stats.index[hash], let found = table.age(of: number),
            let stored = table.get(found), stored.elementsEqual(value)
        {
            age = found
            hit = true
        }
        stats.observe(mode: mode, hit: hit)
        switch (kind, mode == FieldMode.stored, hit) {
        case (.bytes, true, true):
            ProtoVarint.append(age << 1, to: &out)
        case (.bytes, true, false):
            ProtoVarint.append(UInt64(length) << 1 | 1, to: &out)
            out.append(contentsOf: value)
        case (.bytes, false, _):
            ProtoVarint.append(UInt64(length), to: &out)
            out.append(contentsOf: value)
        case (_, true, true):
            ProtoVarint.append(age + 1, to: &out)
        default:
            if mode == FieldMode.stored { out.append(0) }
            // The nested layouts may introduce slots, so the slots are found again afterwards.
            guard encodeNested(child, buffer, node.first, node.last, &out) else { return false }
        }
        if hashed && !hit {
            remember(slot, stored: mode == FieldMode.stored, value, hash)
        }
        return true
    }

    /// Stores `value`, which hashes to `hash`, in the slot's table while it stores, or in its shadow
    /// table while it is literal, and indexes it.
    private func remember(_ slot: Int, stored: Bool, _ value: ArraySlice<UInt8>, _ hash: Int) {
        let stats = self.stats[slot]
        if !stored && !stats.shadowed { return }
        let table = stored ? shared.slots[slot].table! : stats.shadow!
        let number = table.inserted
        let dropped =
            stored
            ? table.push(value, index: stats)
            : table.push(
                value, maxEntries: FieldSenderLimits.shadowEntries, maxBytes: FieldSenderLimits.shadowBytes,
                index: stats)
        held += value.count + FieldCosts.entry - dropped.bytes - dropped.dropped * FieldCosts.entry
        stats.index[hash] = number
    }

    /// Writes a double's or float's bits in the slot's encoding, and updates the sender's view.
    private func encodeFixed(_ slot: Int, _ stats: FieldStats, _ value: UInt64, _ out: inout [UInt8]) {
        let width = shared.slots[slot].kind.width
        let mode = shared.slots[slot].mode
        let x = value ^ shared.slots[slot].prev
        let (control, middle) = fieldXORControl(x, width: width)
        switch mode {
        case FieldMode.raw:
            appendFieldLE(&out, value, width: width)
        case FieldMode.xor:
            out.append(control)
            let shifted = x >> (UInt64(control & 15) * 8)
            for i in stride(from: middle - 1, through: 0, by: -1) {
                out.append(UInt8(truncatingIfNeeded: shifted >> UInt64(8 * i)))
            }
        default:
            if let n = fieldExactDecimal(width: width, value, exp: mode - FieldMode.decimal) {
                let step = fieldZigzag(UInt64(bitPattern: n &- shared.slots[slot].previousDecimal)) &<< 1
                ProtoVarint.append(step, to: &out)
                shared.slots[slot].previousDecimal = n
            } else {
                out.append(1)
                appendFieldLE(&out, value, width: width)
            }
        }
        // The sender's view: the decimal candidate at its own exponent.
        let exact = fieldExactDecimal(width: width, value, exp: stats.exp)
        var decimalLength = width + 1
        if let exact {
            let prev = stats.expPrevOK ? stats.expPrev : 0
            decimalLength = ProtoVarint.size(fieldZigzag(UInt64(bitPattern: exact &- prev)) &<< 1)
        }
        stats.costs.update(0, length: width)
        stats.costs.update(1, length: middle + 1)
        stats.costs.update(2, length: decimalLength)
        stats.expPrev = exact ?? 0
        stats.expPrevOK = exact != nil
        if exact == nil {
            if stats.backoff > 0 {
                stats.backoff -= 1
            } else {
                var found = false
                for exp in 0...FieldLimits.maxExp {
                    if let n = fieldExactDecimal(width: width, value, exp: exp) {
                        stats.exp = exp
                        stats.expPrev = n
                        stats.expPrevOK = true
                        found = true
                        break
                    }
                }
                if !found { stats.backoff = FieldSenderLimits.expBackoff }
            }
        }
        shared.slots[slot].prev = value
    }
}
