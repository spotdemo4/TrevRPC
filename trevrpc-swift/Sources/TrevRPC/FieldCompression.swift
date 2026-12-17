// The codec of field compression, which FIELD_MESSAGE payloads use: a serialized protobuf message
// encoded field by field against the earlier messages of its direction of a call. The format is the
// wire specification's ("Field Compression" in wiki/Protocol-and-Wire-Format.md); `FieldDecoder` is
// its reference here, and the golden vectors in testdata/fields-golden-vectors.txt lock it.
//
// A payload is the message's layout (its tags and their kinds, or a reference to a layout sent
// before) and then each field's value, encoded by the field's slot: integers raw or as deltas,
// doubles and floats raw, combined by XOR with the previous value or as decimal deltas, strings,
// bytes and nested messages literally or as references to the slot's stored values.
//
// The receiver needs no schema: layouts say what kind each field is, and slots and nested types are
// numbered in the order layouts introduce them. It keeps no statistics either: the sender decides
// each slot's encoding and announces changes at the start of a message. How it decides is its own
// business (see `FieldEncoder`), so the heuristics are not part of the format.
//
// Integers wrap at 64 bits, so the arithmetic below uses `&+`, `&-` and `&<<`.

/// Limits fixed by the format.
enum FieldLimits {
    /// The nested message types a direction may introduce, the direction's message type included.
    static let maxTypes = 64
    /// The slots a direction may introduce.
    static let maxSlots = 256
    /// The layouts a direction keeps; a new one replaces the oldest.
    static let layouts = 32
    /// The fields one layout may have.
    static let maxLayoutFields = 128
    /// How deeply messages may nest, the direction's message being depth 0.
    static let maxDepth = 32
    /// The values a storing slot keeps; a new value replaces the oldest ones it needs room for.
    static let maxTableEntries = 128
    /// The total size of the values a storing slot keeps.
    static let maxTableBytes = 4096
    /// The longest string or bytes value a slot stores.
    static let maxStoredBytes = 64
    /// The longest nested message a slot stores.
    static let maxStoredMessage = 128
    /// The slots that may store values at the same time.
    static let maxStoring = 16
    /// The largest decimal exponent of a double or float slot.
    static let maxExp: UInt8 = 9
}

/// The size of a `FieldStep`, for the memory estimates.
private let fieldStepSize = 16

/// The most memory a direction's `FieldDecoder` can hold, in bytes: its stored values, layouts and
/// slots at their limits, with allocation overhead. A call's stream compression budget reserves it
/// for each direction it decodes.
let fieldDecoderMemory =
    FieldLimits.maxStoring * (FieldLimits.maxTableBytes + FieldLimits.maxTableEntries * 40)
    + FieldLimits.layouts * (FieldLimits.maxLayoutFields * fieldStepSize + 64)
    + FieldLimits.maxSlots * 128 + 4096

// MARK: Errors

/// Why a payload was rejected. The direction cannot continue after it.
enum FieldError: Error, Hashable {
    /// The payload is invalid.
    case invalid(String)
    /// The message would be larger than the receiver allows.
    case tooLarge

    var reason: String {
        switch self {
        case .invalid(let reason): reason
        case .tooLarge: "field-compressed message is too large"
        }
    }
}

// MARK: Conversions

/// Maps a 64-bit two's complement integer to an unsigned one that is small when the integer is
/// close to zero.
@inline(__always)
func fieldZigzag(_ x: UInt64) -> UInt64 {
    (x &<< 1) ^ UInt64(bitPattern: Int64(bitPattern: x) >> 63)
}

@inline(__always)
func fieldUnzigzag(_ x: UInt64) -> UInt64 {
    (x >> 1) ^ (0 &- (x & 1))
}

private let fieldPow10: [Double] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9]

/// 10^`exp`.
@inline(__always)
private func pow10(_ exp: UInt8) -> Double {
    Int(exp) < fieldPow10.count ? fieldPow10[Int(exp)] : 1
}

/// The value `n / 10^exp` as a double's bits (`width` 8) or a float's (`width` 4): `n` converted to
/// binary64, divided in binary64 and, for a float, converted to binary32, every step rounding to
/// nearest, ties to even.
func fieldUnscale(width: Int, _ n: Int64, exp: UInt8) -> UInt64 {
    let value = Double(n) / pow10(exp)
    return width == 8 ? value.bitPattern : UInt64(Float(value).bitPattern)
}

/// The decimal integer that unscales exactly to the bits `raw` at `exp`, if there is one.
func fieldExactDecimal(width: Int, _ raw: UInt64, exp: UInt8) -> Int64? {
    let value: Double
    if width == 8 {
        value = Double(bitPattern: raw)
    } else {
        guard raw <= UInt64(UInt32.max) else { return nil }
        value = Double(Float(bitPattern: UInt32(raw)))
    }
    guard value.isFinite else { return nil }
    let n = (value * pow10(exp)).rounded()
    guard n.magnitude < 9_007_199_254_740_992.0 else { return nil }
    let integer = Int64(n)
    return fieldUnscale(width: width, integer, exp: exp) == raw ? integer : nil
}

/// The XOR encoding of `x` at `width`: the control byte (leading zero bytes in the high nibble,
/// trailing ones in the low) and how many bytes follow it.
func fieldXORControl(_ x: UInt64, width: Int) -> (control: UInt8, middle: Int) {
    if x == 0 { return (width == 8 ? 0x80 : 0x40, 0) }
    let lead = max(x.leadingZeroBitCount / 8 - (8 - width), 0)
    let trail = x.trailingZeroBitCount / 8
    return (UInt8(lead << 4 | trail), max(width - lead - trail, 0))
}

/// Appends the low `width` (4 or 8) bytes of `x`, little-endian.
@inline(__always)
func appendFieldLE(_ out: inout [UInt8], _ x: UInt64, width: Int) {
    for i in 0..<width {
        out.append(UInt8(truncatingIfNeeded: x >> UInt64(8 * i)))
    }
}

/// Reads `width` (4 or 8) bytes at `position` as a little-endian integer.
@inline(__always)
func fieldLoadLE(_ buffer: [UInt8], _ position: Int, width: Int) -> UInt64 {
    var value: UInt64 = 0
    for i in (0..<width).reversed() {
        value = value << 8 | UInt64(buffer[position + i])
    }
    return value
}

// MARK: Kinds and encodings

/// What a field is, which its tag's wire type and, for wire type 2, its layout entry say.
enum FieldKind: UInt8, Hashable {
    /// Wire type 0.
    case varint
    /// Wire type 1: a double, fixed64 or sfixed64.
    case i64
    /// Wire type 5: a float, fixed32 or sfixed32.
    case i32
    /// Wire type 2, kind 0: a string, bytes, or a packed repeated field.
    case bytes
    /// Wire type 2, kind 1: a nested message, map entries included.
    case message

    /// The bytes of a fixed-width kind's value.
    var width: Int {
        switch self {
        case .i64: 8
        case .i32: 4
        default: 0
        }
    }

    /// Whether slots of this kind store values.
    var stores: Bool { self == .bytes || self == .message }

    /// Whether `mode` is an encoding of slots of this kind.
    func accepts(_ mode: UInt8) -> Bool {
        switch self {
        case .varint: mode <= FieldMode.zigzagDelta2
        case .i64, .i32: mode <= FieldMode.decimal + FieldLimits.maxExp
        case .bytes, .message: mode <= FieldMode.stored
        }
    }
}

/// The announced bytes of the encodings of each kind.
enum FieldMode {
    // Integers.
    static let raw: UInt8 = 0
    static let delta: UInt8 = 1
    static let delta2: UInt8 = 2
    static let zigzagDelta: UInt8 = 3
    static let zigzagDelta2: UInt8 = 4
    // Doubles and floats: raw and XOR, and `decimal + e` is decimal with exponent `e`.
    static let xor: UInt8 = 1
    static let decimal: UInt8 = 2
    // Strings, bytes and nested messages.
    static let literal: UInt8 = 0
    static let stored: UInt8 = 1
}

// MARK: State both sides keep

/// One field of a layout as it is written: the tag and the kind.
struct FieldEntry: Hashable {
    var tag: UInt64
    var kind: FieldKind
}

/// One field of a layout, as the codec handles it: its tag and its slot.
struct FieldStep {
    var tag: UInt64
    var slot: Int
}

/// The fields of a message of one type, in order.
final class FieldLayout {
    let type: Int
    let steps: [FieldStep]

    init(type: Int, steps: [FieldStep]) {
        self.type = type
        self.steps = steps
    }
}

/// A slot's stored values, oldest first. A reference names a value by its age: 0 is the newest.
final class FieldTable {
    /// `entries[head...]` are the values; the ones before `head` were dropped.
    private var entries: [[UInt8]] = []
    private var head = 0
    private(set) var bytes = 0
    /// The values ever stored, which numbers them from 0.
    private(set) var inserted: UInt64 = 0

    var count: Int { entries.count - head }

    func clear() {
        entries.removeAll()
        head = 0
        bytes = 0
        inserted = 0
    }

    /// Stores `value`, first dropping the oldest values until it has room, in a table of at most
    /// `maxEntries` values and `maxBytes` bytes. The sender, which keeps an index of the table by the
    /// values' hashes, passes its statistics to have the dropped values removed from it. Returns
    /// how many values it dropped and their total size.
    @discardableResult
    func push(
        _ value: ArraySlice<UInt8>, maxEntries: Int = FieldLimits.maxTableEntries,
        maxBytes: Int = FieldLimits.maxTableBytes, index stats: FieldStats? = nil
    ) -> (dropped: Int, bytes: Int) {
        var spare: [UInt8] = []
        var dropped = 0
        var droppedBytes = 0
        while count >= maxEntries || bytes + value.count > maxBytes {
            if count == 0 { break }
            var old: [UInt8] = []
            swap(&old, &entries[head])
            head += 1
            bytes -= old.count
            dropped += 1
            droppedBytes += old.count
            if let stats {
                let number = inserted - UInt64(count) - 1
                let hash = hashFieldBytes(old[...])
                if stats.index[hash] == number { stats.index[hash] = nil }
            }
            spare = old
        }
        if head >= 64 && head * 2 >= entries.count {
            entries.removeFirst(head)
            head = 0
        }
        spare.removeAll(keepingCapacity: true)
        spare.append(contentsOf: value)
        entries.append(spare)
        bytes += value.count
        inserted += 1
        return (dropped, droppedBytes)
    }

    /// The value of age `age`.
    func get(_ age: UInt64) -> [UInt8]? {
        guard age < UInt64(count) else { return nil }
        return entries[entries.count - 1 - Int(age)]
    }

    /// The age of the value numbered `number`, if it is still stored.
    func age(of number: UInt64) -> UInt64? {
        guard number < inserted else { return nil }
        let age = inserted - number - 1
        return age < UInt64(count) ? age : nil
    }

    /// What the table counts toward what the sender's state holds.
    var cost: Int { bytes + count * FieldCosts.entry }

    /// Whether the table has no room for a value of `longest` bytes without dropping one.
    func isFull(longest: Int) -> Bool {
        count >= FieldLimits.maxTableEntries || bytes + longest > FieldLimits.maxTableBytes
    }

    /// An estimate of the table's memory, roughly.
    var memory: Int { bytes + count * 40 }
}

/// A slot's values, as both sides keep them.
struct FieldSlot {
    var kind: FieldKind
    var mode: UInt8
    /// The nested type of a message slot.
    var child: Int
    /// A varint slot's previous value and its deltas, or a fixed-width slot's previous bits.
    var prev: UInt64 = 0
    var delta: UInt64 = 0
    var zigzagDelta: UInt64 = 0
    /// A decimal slot's previous decimal integer.
    var previousDecimal: Int64 = 0
    /// A string, bytes or message slot's stored values.
    let table: FieldTable?

    init(kind: FieldKind, child: Int, mode: UInt8) {
        self.kind = kind
        self.child = child
        self.mode = mode
        table = kind.stores ? FieldTable() : nil
    }

    var isStoring: Bool { kind.stores && mode == FieldMode.stored }

    /// Switches to `mode`, as an announcement says, on both sides.
    mutating func switchMode(_ mode: UInt8) {
        guard mode != self.mode else { return }
        self.mode = mode
        if let table {
            table.clear()
        } else if kind == .i64 || kind == .i32 {
            previousDecimal = 0
        }
    }
}

/// Names a slot: the tag and kind in a nested message type.
struct FieldKey: Hashable {
    var type: Int
    var kind: FieldKind
    var tag: UInt64
}

/// The slots and layouts a direction has introduced, which both sides keep alike.
struct FieldShared {
    var slots: [FieldSlot] = []
    /// Finds a layout entry's slot.
    var keys: [FieldKey: Int] = [:]
    var types = 1
    var layouts: [FieldLayout] = []
    var nextLayout = 0
    /// How many slots store.
    var storing = 0

    /// The slot of `tag` in type `type` with `kind`, introduced if new; `nil` when the limits leave
    /// no room for it.
    mutating func slot(_ type: Int, _ tag: UInt64, _ kind: FieldKind) -> Int? {
        let key = FieldKey(type: type, kind: kind, tag: tag)
        if let slot = keys[key] { return slot }
        guard slots.count < FieldLimits.maxSlots else { return nil }
        var child = 0
        if kind == .message {
            guard types < FieldLimits.maxTypes else { return nil }
            types += 1
            child = types - 1
        }
        // A new string, bytes or message slot stores its values while fewer than `maxStoring` slots
        // do.
        var mode = FieldMode.literal
        if kind.stores && storing < FieldLimits.maxStoring {
            mode = FieldMode.stored
            storing += 1
        }
        let slot = slots.count
        slots.append(FieldSlot(kind: kind, child: child, mode: mode))
        keys[key] = slot
        return slot
    }

    mutating func pushLayout(_ layout: FieldLayout) {
        let position = nextLayout
        nextLayout = (position + 1) % FieldLimits.layouts
        if position < layouts.count {
            layouts[position] = layout
        } else {
            layouts.append(layout)
        }
    }

    /// Applies an announcement to `slot`, keeping count of the slots that store. An invalid one,
    /// including one that would make too many slots store, changes nothing.
    mutating func announce(slot: Int, mode: UInt8) -> Bool {
        guard slot >= 0 && slot < slots.count, slots[slot].kind.accepts(mode) else { return false }
        let was = slots[slot].isStoring
        let will = slots[slot].kind.stores && mode == FieldMode.stored
        if will && !was && storing >= FieldLimits.maxStoring { return false }
        slots[slot].switchMode(mode)
        if will && !was {
            storing += 1
        } else if was && !will {
            storing -= 1
        }
        return true
    }

    /// An estimate of the memory of the state, roughly.
    var memory: Int {
        var total = keys.count * 32
        for slot in slots {
            total += 96 + (slot.table?.memory ?? 0)
        }
        for layout in layouts {
            total += layout.steps.count * fieldStepSize + 64
        }
        return total
    }
}

/// What the sender counts toward what its state holds, in bytes: for each slot, each layout and
/// each layout field, and for each stored value beyond its bytes, the table's entry and the index's.
enum FieldCosts {
    static let slot = 192
    static let layout = 96
    static let layoutField = fieldStepSize + 24
    static let entry = 64
}

// MARK: Decoding

/// One direction's field-compression state, from its receiver's side. After an error it is
/// unusable: every later payload fails.
final class FieldDecoder {
    private(set) var shared = FieldShared()
    /// A scratch list of a new layout's tags and kinds.
    private var entries: [FieldEntry] = []
    private var failed = false

    /// What is left of the payload being decoded, the message so far, and how long it may grow.
    private var input: [UInt8] = []
    private var position = 0
    private var out: [UInt8] = []
    private var limit = 0

    init() {}

    /// An estimate of the memory the decoder holds now, roughly; it never exceeds
    /// `fieldDecoderMemory`.
    var memory: Int { shared.memory }

    /// Decodes the payload of a FIELD_MESSAGE. A message that would be larger than `maxSize` is
    /// rejected with `FieldError.tooLarge` as soon as decoding passes that size.
    func decode(_ payload: [UInt8], maxSize: Int) throws(FieldError) -> [UInt8] {
        guard !failed else { throw .invalid("field compression state is unusable after an error") }
        input = payload
        position = 0
        out = []
        out.reserveCapacity(min(payload.count * 2, maxSize))
        limit = maxSize
        defer {
            input = []
            out = []
        }
        do throws(FieldError) {
            try message(0, depth: 0)
            guard position == input.count else { throw .invalid("FIELD_MESSAGE payload has bytes after its message") }
        } catch {
            failed = true
            throw error
        }
        var message: [UInt8] = []
        swap(&message, &out)
        return message
    }

    private func varint() throws(FieldError) -> UInt64 {
        guard let value = ProtoVarint.read(input, at: &position, end: input.count) else {
            throw .invalid("invalid FIELD_MESSAGE payload")
        }
        return value
    }

    private func byte() throws(FieldError) -> UInt8 {
        guard position < input.count else { throw .invalid("invalid FIELD_MESSAGE payload") }
        defer { position += 1 }
        return input[position]
    }

    private func take(_ count: Int) throws(FieldError) -> Range<Int> {
        guard count >= 0 && count <= input.count - position else { throw .invalid("invalid FIELD_MESSAGE payload") }
        defer { position += count }
        return position..<position + count
    }

    private func takeLE(width: Int) throws(FieldError) -> UInt64 {
        let range = try take(width)
        return fieldLoadLE(input, range.lowerBound, width: width)
    }

    /// Reads a new layout of type `type`, introducing its slots and nested types.
    private func readLayout(_ type: Int) throws(FieldError) -> FieldLayout {
        let count = try varint()
        guard count <= UInt64(FieldLimits.maxLayoutFields) else { throw .invalid("layout has too many fields") }
        entries.removeAll(keepingCapacity: true)
        for _ in 0..<Int(count) {
            let tag = try varint()
            let kind: FieldKind
            switch tag & 7 {
            case 0: kind = .varint
            case 1: kind = .i64
            case 5: kind = .i32
            case 2:
                switch try byte() {
                case 0: kind = .bytes
                case 1: kind = .message
                default: throw .invalid("layout field has an unknown kind")
                }
            default: throw .invalid("layout field has an unsupported wire type")
            }
            guard tag >> 3 != 0 else { throw .invalid("layout field has field number 0") }
            entries.append(FieldEntry(tag: tag, kind: kind))
        }
        var steps: [FieldStep] = []
        steps.reserveCapacity(entries.count)
        for entry in entries {
            guard let slot = shared.slot(type, entry.tag, entry.kind) else {
                throw .invalid("layout introduces too many slots or types")
            }
            steps.append(FieldStep(tag: entry.tag, slot: slot))
        }
        let layout = FieldLayout(type: type, steps: steps)
        shared.pushLayout(layout)
        return layout
    }

    private func announcements() throws(FieldError) {
        var count = try varint()
        while count > 0 {
            count -= 1
            let slot = try varint()
            let mode = try byte()
            guard let slot = Int(exactly: slot), shared.announce(slot: slot, mode: mode) else {
                throw .invalid("announcement names no slot, or an encoding it lacks")
            }
        }
    }

    private func message(_ type: Int, depth: Int) throws(FieldError) {
        guard depth <= FieldLimits.maxDepth else { throw .invalid("messages nest too deeply") }
        var reference = try varint()
        let announced = depth == 0 && reference & 1 == 1
        if depth == 0 { reference >>= 1 }
        let layout: FieldLayout
        if reference == 0 {
            layout = try readLayout(type)
        } else {
            guard reference - 1 < UInt64(shared.layouts.count) else {
                throw .invalid("reference to a layout that does not exist")
            }
            layout = shared.layouts[Int(reference - 1)]
            guard layout.type == type else { throw .invalid("reference to a layout of another type") }
        }
        if announced { try announcements() }
        for step in layout.steps {
            ProtoVarint.append(step.tag, to: &out)
            try field(step.slot, depth: depth)
            if out.count > limit { throw .tooLarge }
        }
    }

    /// Decodes the value of the slot's field and appends it as protobuf writes it.
    private func field(_ slot: Int, depth: Int) throws(FieldError) {
        guard slot < shared.slots.count else { throw .invalid("invalid FIELD_MESSAGE payload") }
        switch shared.slots[slot].kind {
        case .varint:
            let code = try varint()
            let s = shared.slots[slot]
            let value = decodeFieldInt(
                mode: s.mode, code: code, prev: s.prev, delta: s.delta, zigzagDelta: s.zigzagDelta)
            shared.slots[slot].delta = value &- s.prev
            shared.slots[slot].zigzagDelta = fieldUnzigzag(value) &- fieldUnzigzag(s.prev)
            shared.slots[slot].prev = value
            ProtoVarint.append(value, to: &out)
        case .i64, .i32:
            let width = shared.slots[slot].kind.width
            let value = try fixed(slot, width: width)
            shared.slots[slot].prev = value
            appendFieldLE(&out, value, width: width)
        case .bytes:
            try bytes(slot)
        case .message:
            let storing = shared.slots[slot].mode == FieldMode.stored
            var code: UInt64 = 0
            if storing { code = try varint() }
            if code == 0 {
                try nested(slot, child: shared.slots[slot].child, store: storing, depth: depth)
            } else {
                guard let value = shared.slots[slot].table?.get(code - 1) else {
                    throw .invalid("reference to a value that does not exist")
                }
                ProtoVarint.append(UInt64(value.count), to: &out)
                out.append(contentsOf: value)
            }
        }
    }

    /// Decodes a nested message in place behind a one-byte length, which is widened in the rare case
    /// the message is 128 bytes or more, and stores it in a storing slot.
    private func nested(_ slot: Int, child: Int, store: Bool, depth: Int) throws(FieldError) {
        let start = out.count
        out.append(0)
        try message(child, depth: depth + 1)
        let body = start + 1
        let length = out.count - body
        if store && length <= FieldLimits.maxStoredMessage {
            // The slots may have grown meanwhile, so the slot is found again.
            shared.slots[slot].table?.push(out[body...])
        }
        if length < 0x80 {
            out[start] = UInt8(length)
            return
        }
        var prefix: [UInt8] = []
        ProtoVarint.append(UInt64(length), to: &prefix)
        out.replaceSubrange(start..<body, with: prefix)
    }

    /// Reads a double's or float's bits in the slot's encoding.
    private func fixed(_ slot: Int, width: Int) throws(FieldError) -> UInt64 {
        let mode = shared.slots[slot].mode
        switch mode {
        case FieldMode.raw:
            return try takeLE(width: width)
        case FieldMode.xor:
            let control = try byte()
            let lead = Int(control >> 4)
            let trail = Int(control & 15)
            let prev = shared.slots[slot].prev
            if lead == width && trail == 0 { return prev }
            let middle = width - (lead + trail)
            guard middle > 0 else { throw .invalid("XOR control byte out of range") }
            var x: UInt64 = 0
            let range = try take(middle)
            for i in range {
                x = x << 8 | UInt64(input[i])
            }
            return prev ^ (x << UInt64(trail * 8))
        default:
            let code = try varint()
            if code == 1 { return try takeLE(width: width) }
            guard code & 1 == 0 else { throw .invalid("decimal code is odd") }
            let n = shared.slots[slot].previousDecimal &+ Int64(bitPattern: fieldUnzigzag(code >> 1))
            shared.slots[slot].previousDecimal = n
            return fieldUnscale(width: width, n, exp: mode - FieldMode.decimal)
        }
    }

    /// Reads a string or bytes value in the slot's encoding and appends it length-prefixed.
    private func bytes(_ slot: Int) throws(FieldError) {
        guard shared.slots[slot].mode == FieldMode.stored else {
            try literal(try varint())
            return
        }
        let code = try varint()
        if code & 1 == 1 {
            let length = code >> 1
            try literal(length)
            if length <= UInt64(FieldLimits.maxStoredBytes) {
                // The value is the `length` bytes literal just appended.
                shared.slots[slot].table?.push(out[(out.count - Int(length))...])
            }
            return
        }
        guard let value = shared.slots[slot].table?.get(code >> 1) else {
            throw .invalid("reference to a value that does not exist")
        }
        ProtoVarint.append(UInt64(value.count), to: &out)
        out.append(contentsOf: value)
    }

    /// Copies `length` bytes of the payload to the message, length-prefixed.
    private func literal(_ length: UInt64) throws(FieldError) {
        guard let count = Int(exactly: length) else { throw .invalid("invalid FIELD_MESSAGE payload") }
        let range = try take(count)
        ProtoVarint.append(length, to: &out)
        out.append(contentsOf: input[range])
    }
}

/// An integer from its code in encoding `mode`.
@inline(__always)
func decodeFieldInt(mode: UInt8, code: UInt64, prev: UInt64, delta: UInt64, zigzagDelta: UInt64) -> UInt64 {
    switch mode {
    case FieldMode.raw: code
    case FieldMode.delta: prev &+ fieldUnzigzag(code)
    case FieldMode.delta2: prev &+ (delta &+ fieldUnzigzag(code))
    case FieldMode.zigzagDelta: fieldZigzag(fieldUnzigzag(prev) &+ fieldUnzigzag(code))
    default: fieldZigzag(fieldUnzigzag(prev) &+ (zigzagDelta &+ fieldUnzigzag(code)))
    }
}
