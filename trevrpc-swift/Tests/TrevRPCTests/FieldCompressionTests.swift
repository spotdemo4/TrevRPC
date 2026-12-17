// The field compression codec against testdata/fields-golden-vectors.txt, round trips through what
// this client writes, and corrupt payloads.

import Testing

@testable import TrevRPC

/// The hex entries of testdata/fields-golden-vectors.txt, from `TREVRPC_FIELDS_GOLDEN` or the checkout.
let fieldsGolden = goldenBytes(goldenEntries("TREVRPC_FIELDS_GOLDEN", "fields-golden-vectors.txt"))

/// The names of the golden sequences of `kind` (`fields`, `zfields` or `bad`).
func fieldVectorNames(_ kind: String) -> [String] {
    Set(
        fieldsGolden.keys.compactMap { key -> String? in
            let parts = key.split(separator: ".")
            return parts.count == 4 && parts[0] == kind ? String(parts[1]) : nil
        }
    ).sorted()
}

/// The payloads and messages of the golden sequence `prefix`, in order; a sequence without messages
/// has empty ones.
func fieldVectorSequence(_ prefix: String) -> [(payload: [UInt8], message: [UInt8])] {
    var sequence: [(payload: [UInt8], message: [UInt8])] = []
    while let payload = fieldsGolden["\(prefix).\(sequence.count).payload"] {
        sequence.append((payload, fieldsGolden["\(prefix).\(sequence.count).message"] ?? []))
    }
    return sequence
}

/// A seeded generator, so a failing run repeats.
struct FieldRandom: RandomNumberGenerator {
    var state: UInt64

    init(seed: UInt64) {
        state = seed
    }

    mutating func next() -> UInt64 {
        state = state &+ 0x9e37_79b9_7f4a_7c15
        var z = state
        z = (z ^ (z >> 30)) &* 0xbf58_476d_1ce4_e5b9
        z = (z ^ (z >> 27)) &* 0x94d0_49bb_1331_11eb
        return z ^ (z >> 31)
    }

    mutating func below(_ n: Int) -> Int {
        Int.random(in: 0..<n, using: &self)
    }
}

func fieldTag(_ out: inout [UInt8], _ field: UInt64, _ wire: UInt64) {
    ProtoVarint.append(field << 3 | wire, to: &out)
}

func fieldLengthDelimited(_ out: inout [UInt8], _ field: UInt64, _ value: [UInt8]) {
    fieldTag(&out, field, 2)
    ProtoVarint.append(UInt64(value.count), to: &out)
    out.append(contentsOf: value)
}

/// A random canonical message: varints, doubles, floats, strings, bytes and nested messages, with
/// fields repeated and values that repeat across messages.
func randomFieldMessage(_ rng: inout FieldRandom, depth: Int = 0) -> [UInt8] {
    var message: [UInt8] = []
    for _ in 0..<rng.below(8) {
        let field = UInt64(rng.below(6) + 1)
        switch rng.below(depth < 3 ? 6 : 5) {
        case 0:
            fieldTag(&message, field, 0)
            switch rng.below(3) {
            case 0: ProtoVarint.append(UInt64(rng.below(4)), to: &message)
            case 1: ProtoVarint.append(UInt64(rng.below(1000)) + 1_790_000_000_000, to: &message)
            default: ProtoVarint.append(rng.next(), to: &message)
            }
        case 1:
            fieldTag(&message, field, 1)
            let bits: UInt64
            switch rng.below(4) {
            case 0: bits = (Double(rng.below(100_000)) / 100).bitPattern
            case 1: bits = Double.nan.bitPattern
            case 2: bits = (-0.0).bitPattern
            default: bits = rng.next()
            }
            appendFieldLE(&message, bits, width: 8)
        case 2:
            fieldTag(&message, field, 5)
            appendFieldLE(&message, UInt64((Float(rng.below(1000)) / 10).bitPattern), width: 4)
        case 3:
            switch rng.below(3) {
            case 0: fieldLengthDelimited(&message, field, Array("value-\(rng.below(5))".utf8))
            case 1:
                fieldLengthDelimited(
                    &message, field, (0..<rng.below(80)).map { _ in UInt8(truncatingIfNeeded: rng.next()) })
            default: fieldLengthDelimited(&message, field, Array("line one\nline two".utf8))
            }
        case 4:
            // A long string, past every stored-value limit.
            fieldLengthDelimited(&message, field, [UInt8](repeating: UInt8(ascii: "x"), count: rng.below(200) + 100))
        default:
            fieldLengthDelimited(&message, field, randomFieldMessage(&rng, depth: depth + 1))
        }
    }
    return message
}

/// Encodes `messages` as one direction and decodes them, checking every message round-trips and the
/// states stay within their memory limits; returns the payload sizes.
@discardableResult
func fieldRoundTrip(_ messages: [[UInt8]], sourceLocation: SourceLocation = #_sourceLocation) throws -> [Int] {
    let sender = FieldEncoder()
    let receiver = FieldDecoder()
    var sizes: [Int] = []
    for (i, message) in messages.enumerated() {
        var payload: [UInt8] = []
        try #require(
            sender.encode(message, into: &payload), "message \(i) was declined", sourceLocation: sourceLocation)
        let output = try receiver.decode(payload, maxSize: 1 << 20)
        #expect(output == message, "message \(i)", sourceLocation: sourceLocation)
        #expect(receiver.memory <= fieldDecoderMemory && sender.memory <= fieldEncoderMemory, "message \(i)")
        #expect(sender.held > 0 && sender.held <= fieldEncoderMemory, "message \(i)")
        sizes.append(payload.count)
    }
    return sizes
}

@Suite struct FieldCodecTests {
    // MARK: Golden vectors

    @Test func theDecoderFollowsTheGoldenVectors() throws {
        var checked = 0
        for name in fieldVectorNames("fields") {
            let decoder = FieldDecoder()
            for (i, entry) in fieldVectorSequence("fields.\(name)").enumerated() {
                let message = try decoder.decode(entry.payload, maxSize: defaultMaxFrameSize)
                #expect(message == entry.message, "fields.\(name).\(i)")
                checked += 1
            }
        }
        for name in fieldVectorNames("zfields") {
            let decoder = FieldDecoder()
            let zstd = StreamDecompressor()
            for (i, entry) in fieldVectorSequence("zfields.\(name)").enumerated() {
                let payload = try zstd.decompress(entry.payload, accepted: [0: .plain], maxSize: defaultMaxFrameSize)
                let message = try decoder.decode(payload, maxSize: defaultMaxFrameSize)
                #expect(message == entry.message, "zfields.\(name).\(i)")
                checked += 1
            }
        }
        let bad = fieldVectorNames("bad")
        #expect(bad.count == 13)
        for name in bad {
            let decoder = FieldDecoder()
            let payloads = fieldVectorSequence("bad.\(name)").map(\.payload)
            for payload in payloads.dropLast() {
                _ = try decoder.decode(payload, maxSize: defaultMaxFrameSize)
            }
            do throws(FieldError) {
                _ = try decoder.decode(payloads.last!, maxSize: defaultMaxFrameSize)
                Issue.record("bad.\(name): the last payload was accepted")
            } catch {
                #expect(error != .tooLarge, "bad.\(name) failed as too large, not as invalid")
            }
            checked += 1
        }
        #expect(checked > 100)
    }

    @Test func aMessagePastTheLimitIsTooLarge() throws {
        let entry = try #require(fieldVectorSequence("fields.nested").first)
        #expect(throws: FieldError.tooLarge) {
            try FieldDecoder().decode(entry.payload, maxSize: entry.message.count - 1)
        }
        #expect(try FieldDecoder().decode(entry.payload, maxSize: entry.message.count) == entry.message)
    }

    @Test(arguments: fieldVectorNames("fields"))
    func theEncoderReproducesTheGoldenMessages(name: String) throws {
        try fieldRoundTrip(fieldVectorSequence("fields.\(name)").map(\.message))
    }

    // MARK: Round trips

    @Test func randomMessagesRoundTrip() throws {
        for seed in UInt64(0)..<40 {
            var rng = FieldRandom(seed: seed)
            let sender = FieldEncoder()
            let receiver = FieldDecoder()
            for i in 0..<300 {
                let original = randomFieldMessage(&rng)
                var payload: [UInt8] = []
                guard sender.encode(original, into: &payload) else {
                    // Random structures use up the slots; nothing else may decline a canonical
                    // message.
                    #expect(
                        sender.shared.slots.count + 64 > FieldLimits.maxSlots
                            || sender.shared.types + 16 > FieldLimits.maxTypes, "seed \(seed), message \(i)")
                    #expect(payload.isEmpty)
                    continue
                }
                #expect(try receiver.decode(payload, maxSize: 1 << 20) == original, "seed \(seed), message \(i)")
                #expect(receiver.memory <= fieldDecoderMemory && sender.memory <= fieldEncoderMemory)
                #expect(sender.held > 0 && sender.held <= fieldEncoderMemory)
            }
        }
    }

    @Test func aCorrelatedStreamShrinks() throws {
        // A clock, a price in cents, a constant name and a repeated nested label.
        let messages = (0..<500).map { i -> [UInt8] in
            var message: [UInt8] = []
            fieldLengthDelimited(&message, 1, Array("AAPL1".utf8))
            fieldTag(&message, 2, 0)
            ProtoVarint.append(1_790_000_000_000 + UInt64(i) * 1000, to: &message)
            fieldTag(&message, 3, 1)
            appendFieldLE(&message, (Double(10_000 + i % 7) / 100).bitPattern, width: 8)
            var label: [UInt8] = []
            fieldLengthDelimited(&label, 1, Array("host".utf8))
            fieldLengthDelimited(&label, 2, Array("web-01".utf8))
            fieldLengthDelimited(&message, 4, label)
            return message
        }
        let sizes = try fieldRoundTrip(messages)
        #expect(sizes[499] * 4 <= messages[499].count, "\(sizes[499]) of \(messages[499].count) bytes")
    }

    @Test func theEncoderDeclinesWhatItCannotReproduce() throws {
        let encoder = FieldEncoder()
        // An overlong varint, a group, a truncated field, field number 0.
        for message: [UInt8] in [[0x08, 0x81, 0x00], [0x0b, 0x0c], [0x0a, 0x05, 0x61], [0x00, 0x01]] {
            var out: [UInt8] = []
            #expect(!encoder.encode(message, into: &out) && out.isEmpty, "\(message)")
        }
        // Then encodes normally.
        var out: [UInt8] = []
        #expect(encoder.encode([0x08, 0x01], into: &out))
        // A failed encode leaves what the caller had in out alone.
        var prefix = Array("keep".utf8)
        #expect(!encoder.encode([0x0b, 0x0c], into: &prefix))
        #expect(prefix == Array("keep".utf8))
    }

    @Test func nestedMessageLengthsWiden() throws {
        let messages = [125, 126, 127, 128, 300, 20_000].map { n -> [UInt8] in
            var nested: [UInt8] = []
            fieldLengthDelimited(&nested, 1, [UInt8](repeating: 0xff, count: n))
            var message: [UInt8] = []
            fieldLengthDelimited(&message, 6, nested)
            return message
        }
        try fieldRoundTrip(messages)
    }

    @Test func storingStartsAndStops() throws {
        // 400 random IDs, then four values repeating, then random IDs again.
        var rng = FieldRandom(seed: 7)
        let messages = (0..<1600).map { i -> [UInt8] in
            var value: [UInt8] = []
            appendFieldLE(&value, i >= 400 && i < 1200 ? UInt64(i % 4) : rng.next(), width: 8)
            var message: [UInt8] = []
            fieldLengthDelimited(&message, 5, value)
            return message
        }
        let sizes = try fieldRoundTrip(messages)
        // Stored again: a layout reference and a value reference.
        #expect(sizes[1199] == 2, "\(sizes[1190..<1200])")
        // Back to literals: the reference, the length and eight bytes.
        #expect(sizes[1599] == 10, "\(sizes[1590...])")
    }

    /// Pins the order in which an encoder applies a slot's change of encoding and introduces the
    /// slots of a new layout: the receiver reads the layout first, and the number of slots that store
    /// decides the encoding a new slot starts with.
    @Test(arguments: [true, false])
    func announcementsFollowTheLayout(stopping: Bool) throws {
        var rng = FieldRandom(seed: 3)
        let sender = FieldEncoder()
        let receiver = FieldDecoder()
        // The message has fields 1 to `fields`, which are constant but the sixteenth, whose value is
        // random or the constant "shadow".
        func message(_ fields: Int, random: Bool) -> [UInt8] {
            var message: [UInt8] = []
            for field in 1...fields {
                var value = Array("constant-\(field)".utf8)
                if field == 16 {
                    value = Array("shadow".utf8)
                    if random {
                        value = []
                        appendFieldLE(&value, rng.next(), width: 8)
                    }
                }
                fieldLengthDelimited(&message, UInt64(field), value)
            }
            return message
        }
        func send(_ message: [UInt8]) throws {
            var payload: [UInt8] = []
            try #require(sender.encode(message, into: &payload), "declined")
            #expect(try receiver.decode(payload, maxSize: 1 << 20) == message)
        }
        // The first sixteen string slots store, the sixteenth of them without a hit, which makes the
        // sender announce that it stops storing it once its table is full, with every value a miss.
        for _ in 0..<FieldLimits.maxTableEntries {
            try send(message(16, random: true))
        }
        if stopping {
            // That announcement comes with a message that has a new field, whose slot starts literal
            // on the receiver's side, where it follows the layout, and on the sender's, where the
            // slot that stops is still counted.
            try send(message(17, random: true))
            #expect(sender.shared.slots[16].mode == FieldMode.literal)
            return
        }
        // The sixteenth slot, now literal, sees its values hit its shadow table, which makes the
        // sender want to announce that it stores again, with a message that has a new field. The new
        // slot starts storing, since only fifteen do when the receiver reads the layout, and the
        // announcement, which would make a seventeenth store, is not made.
        for _ in 0..<8 {
            try send(message(16, random: false))
        }
        try send(message(17, random: false))
        #expect(sender.shared.slots[16].mode == FieldMode.stored)
        #expect(sender.shared.slots[15].mode == FieldMode.literal)
    }

    /// What the encoder's state holds, recounted as `FieldEncoder.held` counts it as the state
    /// changes.
    private func heldBy(_ encoder: FieldEncoder) -> Int {
        var held = encoder.stats.count * FieldCosts.slot
        for key in encoder.layoutKeys {
            held += FieldCosts.layout + key.count * FieldCosts.layoutField
        }
        for (i, slot) in encoder.shared.slots.enumerated() {
            held += (slot.table?.cost ?? 0) + (encoder.stats[i].shadow?.cost ?? 0)
        }
        return held
    }

    @Test func heldCountsTheEncodersState() throws {
        for seed in UInt64(0)..<8 {
            var rng = FieldRandom(seed: seed)
            let encoder = FieldEncoder()
            #expect(encoder.held == 0)
            for i in 0..<200 {
                var out: [UInt8] = []
                guard encoder.encode(randomFieldMessage(&rng), into: &out) else { continue }
                #expect(encoder.held == heldBy(encoder), "seed \(seed), message \(i)")
            }
        }
        // Values that repeat make slots start and stop storing, which empties their tables.
        var rng = FieldRandom(seed: 77)
        let encoder = FieldEncoder()
        for i in 0..<1600 {
            var value: [UInt8] = []
            appendFieldLE(&value, i >= 400 && i < 1200 ? UInt64(i % 4) : rng.next(), width: 8)
            var message: [UInt8] = []
            fieldLengthDelimited(&message, 5, value)
            var out: [UInt8] = []
            #expect(encoder.encode(message, into: &out), "message \(i) was declined")
            #expect(encoder.held == heldBy(encoder), "message \(i)")
        }
    }

    // MARK: Failures

    @Test func aMessageTooLargeStopsDecoding() throws {
        var message: [UInt8] = []
        for _ in 0..<50 {
            fieldLengthDelimited(&message, 1, [UInt8](repeating: UInt8(ascii: "z"), count: 60))
        }
        var payload: [UInt8] = []
        #expect(FieldEncoder().encode(message, into: &payload))
        #expect(throws: FieldError.tooLarge) { try FieldDecoder().decode(payload, maxSize: 1000) }
        #expect(try FieldDecoder().decode(payload, maxSize: message.count) == message)
    }

    @Test func theDecoderIsUnusableAfterAnError() throws {
        let encoder = FieldEncoder()
        let decoder = FieldDecoder()
        var payload: [UInt8] = []
        #expect(encoder.encode([0x08, 0x01], into: &payload))
        #expect(throws: FieldError.self) { try decoder.decode(Array(payload.dropLast()), maxSize: 1 << 10) }
        #expect(throws: FieldError.self) { try decoder.decode(payload, maxSize: 1 << 10) }
    }

    @Test func corruptPayloadsNeverCrash() throws {
        var rng = FieldRandom(seed: 99)
        let encoder = FieldEncoder()
        var payloads: [[UInt8]] = []
        for i in 0..<200 {
            var payload: [UInt8] = []
            try #require(encoder.encode(randomFieldMessage(&rng), into: &payload), "message \(i) was declined")
            payloads.append(payload)
        }
        for trial in 0..<1500 {
            let decoder = FieldDecoder()
            let corruptAt = rng.below(payloads.count)
            for (i, original) in payloads.enumerated() {
                var payload = original
                if i == corruptAt && !payload.isEmpty {
                    switch trial % 3 {
                    case 0: payload[rng.below(payload.count)] ^= 1 << UInt8(rng.below(8))
                    case 1: payload.removeSubrange(rng.below(payload.count)...)
                    default: payload.append(UInt8(truncatingIfNeeded: rng.next()))
                    }
                }
                guard (try? decoder.decode(payload, maxSize: 1 << 16)) != nil else { break }
                #expect(decoder.memory <= fieldDecoderMemory, "trial \(trial)")
            }
        }
    }

    // MARK: Conversions and tables

    @Test func varintsReadAnyEncodingOfTenBytesOrFewer() {
        for x: UInt64 in [0, 1, 127, 128, 300, UInt64(UInt32.max), UInt64.max] {
            var encoded: [UInt8] = []
            ProtoVarint.append(x, to: &encoded)
            #expect(encoded.count == ProtoVarint.size(x))
            var offset = 0
            #expect(ProtoVarint.read(encoded, at: &offset, end: encoded.count) == x && offset == encoded.count)
            offset = 0
            #expect(ProtoVarint.readMinimal(encoded, at: &offset, end: encoded.count) == x)
            #expect(fieldUnzigzag(fieldZigzag(x)) == x)
        }
        let tooBig = [UInt8](repeating: 0xff, count: 9) + [0x02]
        let tenBytes = [UInt8](repeating: 0xff, count: 9) + [0x01]
        let cases: [(name: String, bytes: [UInt8], canonical: Bool, value: UInt64?)] = [
            ("overlong", [0x80, 0x00], false, 0),
            ("too big", tooBig, false, nil),
            ("ten bytes", tenBytes, true, UInt64.max),
            ("eleven", [UInt8](repeating: 0x80, count: 10) + [0x00], false, nil),
            ("truncated", [0x80], false, nil),
            ("empty", [], false, nil),
        ]
        for test in cases {
            var offset = 0
            #expect(ProtoVarint.read(test.bytes, at: &offset, end: test.bytes.count) == test.value, "\(test.name)")
            offset = 0
            let minimal = ProtoVarint.readMinimal(test.bytes, at: &offset, end: test.bytes.count)
            #expect((minimal != nil) == (test.value != nil && test.canonical), "\(test.name) minimal")
        }
    }

    @Test func decimalsUseBinaryRounding() {
        // n / 10^e in binary64, and for a float rounded again to binary32.
        let cases: [(width: Int, n: Int64, exp: UInt8, want: UInt64)] = [
            (8, 12345, 2, (123.45 as Double).bitPattern),
            (8, -1, 9, (-1e-9 as Double).bitPattern),
            (4, 12345, 2, UInt64((123.45 as Float).bitPattern)),
            (4, 1, 1, UInt64((0.1 as Float).bitPattern)),
            (8, 0, 3, 0),
        ]
        for test in cases {
            #expect(fieldUnscale(width: test.width, test.n, exp: test.exp) == test.want, "\(test)")
            #expect(fieldExactDecimal(width: test.width, test.want, exp: test.exp) == test.n, "\(test)")
        }
        for value in [Double.nan, .infinity, -0.0, 1e300] {
            #expect(fieldExactDecimal(width: 8, value.bitPattern, exp: 2) == nil, "\(value)")
        }
    }

    @Test func xorControlCountsLeadingAndTrailingZeroBytes() {
        #expect(fieldXORControl(0, width: 8) == (0x80, 0))
        #expect(fieldXORControl(0, width: 4) == (0x40, 0))
        #expect(fieldXORControl(0x00ff_0000, width: 4) == (0x12, 1))
        #expect(fieldXORControl(0x0100_0000_0000_0000, width: 8) == (0x07, 1))
        #expect(fieldXORControl(1, width: 8) == (0x70, 1))
    }

    @Test func aTableDropsTheOldestValues() {
        let table = FieldTable()
        let stats = FieldStats(kind: .bytes, shadowed: false)
        for i in 0..<300 {
            let digits = String(i)
            let value = Array(("value-" + String(repeating: "0", count: 3 - digits.count) + digits).utf8)
            let number = table.inserted
            table.push(value[...], index: stats)
            stats.index[hashFieldBytes(value[...])] = number
            #expect(table.count <= FieldLimits.maxTableEntries && table.bytes <= FieldLimits.maxTableBytes)
            #expect(table.get(0) == value)
        }
        #expect(table.count == FieldLimits.maxTableEntries && stats.index.count == FieldLimits.maxTableEntries)
        #expect(table.age(of: 299) == 0)
        #expect(table.age(of: UInt64(299 - FieldLimits.maxTableEntries)) == nil)
        // Large values drop several at once.
        table.push([UInt8](repeating: UInt8(ascii: "x"), count: FieldLimits.maxTableBytes)[...], index: stats)
        #expect(table.count == 1 && table.bytes == FieldLimits.maxTableBytes)
    }

    @Test func textIsWhatUTF8WithoutControlCharactersIs() {
        func text(_ bytes: [UInt8]) -> Bool { fieldLooksLikeText(bytes, 0..<bytes.count) }
        #expect(text(Array("héllo wörld ✓ 😀".utf8)))
        #expect(!text([]))
        #expect(!text(Array("line\nbreak".utf8)) && !text([0x7f]) && !text([0x00]))
        // A truncated sequence, an overlong form, a surrogate, a value past U+10FFFF, a stray
        // continuation byte.
        for invalid: [UInt8] in [
            [0xc3], [0xc0, 0x80], [0xed, 0xa0, 0x80], [0xf4, 0x90, 0x80, 0x80], [0x80], [0xe2, 0x82],
        ] {
            #expect(!text(invalid), "\(invalid)")
        }
    }

    @Test func aValueParsesAsAMessageOnlyIfCanonical() {
        func parses(_ bytes: [UInt8]) -> Bool { fieldParsesAsMessage(bytes, 0..<bytes.count) }
        #expect(parses([0x08, 0x01, 0x12, 0x02, 0x61, 0x62]) && parses([]))
        #expect(
            !parses([0x08, 0x81, 0x00]) && !parses([0x0b, 0x0c]) && !parses([0x0a, 0x05, 0x61])
                && !parses([0x00, 0x01]))
        #expect(!parses([0x09, 0x00, 0x00]))
    }
}
