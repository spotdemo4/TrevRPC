// QUIC variable-length integers (RFC 9000, section 16), which frame headers use.

/// QUIC variable-length integers.
public enum Varint {
    /// The largest value a QUIC variable-length integer holds.
    public static let max: UInt64 = (1 << 62) - 1

    /// The length of the minimal encoding of `value`.
    @inlinable
    public static func length(_ value: UInt64) -> Int {
        if value < 0x40 { return 1 }
        if value < 0x4000 { return 2 }
        if value < 0x4000_0000 { return 4 }
        return 8
    }

    /// Appends the minimal encoding of `value`, which must be at most ``max``.
    @inlinable
    public static func append(_ value: UInt64, to out: inout [UInt8]) {
        precondition(value <= max, "varint \(value) out of range")
        switch length(value) {
        case 1:
            out.append(UInt8(value))
        case 2:
            out.append(UInt8(truncatingIfNeeded: value >> 8) | 0x40)
            out.append(UInt8(truncatingIfNeeded: value))
        case 4:
            out.append(UInt8(truncatingIfNeeded: value >> 24) | 0x80)
            out.append(UInt8(truncatingIfNeeded: value >> 16))
            out.append(UInt8(truncatingIfNeeded: value >> 8))
            out.append(UInt8(truncatingIfNeeded: value))
        default:
            out.append(UInt8(truncatingIfNeeded: value >> 56) | 0xC0)
            for shift in stride(from: 48, through: 0, by: -8) {
                out.append(UInt8(truncatingIfNeeded: value >> UInt64(shift)))
            }
        }
    }

    /// The minimal encoding of `value`.
    @inlinable
    public static func encode(_ value: UInt64) -> [UInt8] {
        var out: [UInt8] = []
        out.reserveCapacity(length(value))
        append(value, to: &out)
        return out
    }

    /// Decodes the varint at `offset` of `bytes`, accepting any valid encoding. Returns the value
    /// and the offset after it, or `nil` when `bytes` ends first.
    @inlinable
    public static func decode<C: RandomAccessCollection>(_ bytes: C, at offset: C.Index) -> (UInt64, C.Index)?
    where C.Element == UInt8 {
        guard offset < bytes.endIndex else { return nil }
        let first = bytes[offset]
        let length = 1 << Int(first >> 6)
        guard bytes.distance(from: offset, to: bytes.endIndex) >= length else { return nil }
        var value = UInt64(first & 0x3F)
        var index = bytes.index(after: offset)
        for _ in 1..<length {
            value = value << 8 | UInt64(bytes[index])
            index = bytes.index(after: index)
        }
        return (value, index)
    }
}
