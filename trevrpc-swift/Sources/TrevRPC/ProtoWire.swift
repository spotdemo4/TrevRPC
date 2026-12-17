// The protobuf wire format, coded by hand for the protocol's control messages, so the runtime needs
// no generated code for them. Senders write fields in field-number order, leave out default values
// and sort map entries by key, so the bytes match the golden vectors. Receivers skip unknown fields
// of every wire type.

/// A control message that does not decode.
struct WireError: Error, CustomStringConvertible {
    var description: String

    init(_ description: String) {
        self.description = description
    }
}

/// Protobuf varints (unsigned LEB128), apart from a message's fields: field compression reads and
/// writes them as its payloads' integers.
enum ProtoVarint {
    /// The length of the minimal encoding of `value`.
    @inline(__always)
    static func size(_ value: UInt64) -> Int {
        value == 0 ? 1 : (70 - value.leadingZeroBitCount) / 7
    }

    /// Appends the minimal encoding of `value`.
    @inline(__always)
    static func append(_ value: UInt64, to out: inout [UInt8]) {
        var value = value
        while value > 0x7F {
            out.append(UInt8(truncatingIfNeeded: value) | 0x80)
            value >>= 7
        }
        out.append(UInt8(value))
    }

    /// Reads a varint at `offset` of `bytes`, which must end at or before `end`, and moves `offset`
    /// past it. Accepts any encoding of up to 10 bytes whose value fits 64 bits; `nil`, leaving
    /// `offset` alone, for anything else.
    @inline(__always)
    static func read(_ bytes: [UInt8], at offset: inout Int, end: Int) -> UInt64? {
        var value: UInt64 = 0
        var index = offset
        var shift: UInt64 = 0
        while index < end {
            let byte = bytes[index]
            index += 1
            if shift == 63 && byte > 1 { return nil }
            value |= UInt64(byte & 0x7F) &<< shift
            if byte < 0x80 {
                offset = index
                return value
            }
            shift += 7
            if shift > 63 { return nil }
        }
        return nil
    }

    /// Like ``read(_:at:end:)``, but only for the minimal encoding of its value, which writing it back
    /// reproduces.
    @inline(__always)
    static func readMinimal(_ bytes: [UInt8], at offset: inout Int, end: Int) -> UInt64? {
        var index = offset
        guard let value = read(bytes, at: &index, end: end), index - offset == size(value) else { return nil }
        offset = index
        return value
    }
}

/// Appends protobuf fields.
struct ProtoWriter {
    var bytes: [UInt8] = []

    mutating func uvarint(_ value: UInt64) {
        ProtoVarint.append(value, to: &bytes)
    }

    mutating func tag(_ number: UInt32, _ wireType: UInt8) {
        uvarint(UInt64(number) << 3 | UInt64(wireType))
    }

    /// A varint field, left out when zero.
    mutating func varintField(_ number: UInt32, _ value: UInt64) {
        guard value != 0 else { return }
        tag(number, 0)
        uvarint(value)
    }

    /// A varint field written even when zero.
    mutating func explicitVarintField(_ number: UInt32, _ value: UInt64) {
        tag(number, 0)
        uvarint(value)
    }

    mutating func boolField(_ number: UInt32, _ value: Bool) {
        varintField(number, value ? 1 : 0)
    }

    /// A length-delimited field, written even when empty.
    mutating func lengthField<C: Collection>(_ number: UInt32, _ data: C) where C.Element == UInt8 {
        tag(number, 2)
        uvarint(UInt64(data.count))
        bytes.append(contentsOf: data)
    }

    /// A string field, left out when empty.
    mutating func stringField(_ number: UInt32, _ value: String) {
        guard !value.isEmpty else { return }
        lengthField(number, Array(value.utf8))
    }

    /// A `map<string, bytes>` field, its entries sorted by key.
    mutating func mapField(_ number: UInt32, _ entries: Metadata) {
        for key in entries.keys.sorted() {
            let value = entries[key]!
            var entry = ProtoWriter()
            entry.stringField(1, key)
            if !value.isEmpty {
                entry.lengthField(2, value)
            }
            lengthField(number, entry.bytes)
        }
    }
}

/// One field read from a message.
struct ProtoField {
    enum Value {
        case varint(UInt64)
        case fixed64(UInt64)
        case fixed32(UInt32)
        case bytes(ArraySlice<UInt8>)
    }

    var number: UInt32
    var value: Value
}

/// Reads a message's fields in order. Groups are skipped.
struct ProtoReader {
    private let data: [UInt8]
    private var offset: Int

    init(_ data: [UInt8]) {
        self.data = data
        offset = 0
    }

    init(_ data: ArraySlice<UInt8>) {
        self.init(Array(data))
    }

    mutating func next() throws(WireError) -> ProtoField? {
        guard offset < data.count else { return nil }
        let key = try uvarint()
        let number = key >> 3
        let wireType = key & 7
        guard number != 0 else { throw WireError("field number 0") }
        guard number <= UInt64(UInt32.max >> 3) else { throw WireError("field number out of range") }
        let fieldNumber = UInt32(number)
        switch wireType {
        case 0:
            return ProtoField(number: fieldNumber, value: .varint(try uvarint()))
        case 1:
            guard data.count - offset >= 8 else { throw WireError("truncated fixed64") }
            var value: UInt64 = 0
            for i in (0..<8).reversed() { value = value << 8 | UInt64(data[offset + i]) }
            offset += 8
            return ProtoField(number: fieldNumber, value: .fixed64(value))
        case 2:
            let length = try uvarint()
            guard length <= UInt64(data.count - offset) else {
                throw WireError("truncated length-delimited field")
            }
            let end = offset + Int(length)
            defer { offset = end }
            return ProtoField(number: fieldNumber, value: .bytes(data[offset..<end]))
        case 5:
            guard data.count - offset >= 4 else { throw WireError("truncated fixed32") }
            var value: UInt32 = 0
            for i in (0..<4).reversed() { value = value << 8 | UInt32(data[offset + i]) }
            offset += 4
            return ProtoField(number: fieldNumber, value: .fixed32(value))
        case 3:
            try skipGroup(fieldNumber)
            return try next()
        default:
            throw WireError("invalid wire type \(wireType)")
        }
    }

    private mutating func uvarint() throws(WireError) -> UInt64 {
        var value: UInt64 = 0
        var shift: UInt64 = 0
        while true {
            guard offset < data.count else { throw WireError("truncated varint") }
            let byte = data[offset]
            offset += 1
            if shift == 63 && byte > 1 { throw WireError("varint overflows 64 bits") }
            value |= UInt64(byte & 0x7F) << shift
            if byte < 0x80 { return value }
            shift += 7
            if shift > 63 { throw WireError("varint is longer than 10 bytes") }
        }
    }

    private mutating func skipGroup(_ number: UInt32) throws(WireError) {
        var depth: [UInt64] = [UInt64(number)]
        while let open = depth.last {
            let key = try uvarint()
            let fieldNumber = key >> 3
            switch key & 7 {
            case 0: _ = try uvarint()
            case 1: offset += 8
            case 2:
                let length = try uvarint()
                guard length <= UInt64(data.count) else { throw WireError("truncated group") }
                offset += Int(length)
            case 5: offset += 4
            case 3: depth.append(fieldNumber)
            case 4:
                guard open == fieldNumber else { throw WireError("mismatched end group") }
                depth.removeLast()
            default: throw WireError("invalid wire type \(key & 7)")
            }
            guard offset <= data.count else { throw WireError("truncated group") }
        }
    }
}

extension ProtoField.Value {
    func string() throws(WireError) -> String {
        guard case .bytes(let value) = self else {
            throw WireError("string field with a non-length-delimited wire type")
        }
        guard let string = String(validating: value, as: UTF8.self) else {
            throw WireError("string field is not UTF-8")
        }
        return string
    }

    func bytes() throws(WireError) -> [UInt8] {
        guard case .bytes(let value) = self else {
            throw WireError("bytes field with a non-length-delimited wire type")
        }
        return Array(value)
    }

    func integer() throws(WireError) -> UInt64 {
        switch self {
        case .varint(let value), .fixed64(let value): return value
        case .fixed32(let value): return UInt64(value)
        case .bytes: throw WireError("integer field with a length-delimited wire type")
        }
    }

    func uint32() throws(WireError) -> UInt32 {
        UInt32(truncatingIfNeeded: try integer())
    }

    func bool() throws(WireError) -> Bool {
        try integer() != 0
    }

    /// Adds a `map<string, bytes>` entry to `map`.
    func mapEntry(into map: inout Metadata) throws(WireError) {
        var reader = ProtoReader(try bytes())
        var key = ""
        var value: [UInt8] = []
        while let field = try reader.next() {
            switch field.number {
            case 1: key = try field.value.string()
            case 2: value = try field.value.bytes()
            default: break
            }
        }
        map[key] = value
    }
}
