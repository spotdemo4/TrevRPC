// Metadata: maps from lowercase ASCII keys to byte values, with the protocol's limits.

/// Metadata: keys to their byte values. Request metadata, response headers and trailing metadata
/// all take this form.
public typealias Metadata = [String: [UInt8]]

extension Dictionary where Key == String, Value == [UInt8] {
    /// Metadata whose values are the UTF-8 encodings of `strings`.
    public init(strings: [String: String]) {
        self = strings.mapValues { Array($0.utf8) }
    }

    /// The UTF-8 string value of `key`, or `nil` when it is absent or not UTF-8.
    public func string(_ key: String) -> String? {
        self[key].flatMap { String(validating: $0, as: UTF8.self) }
    }
}

enum MetadataLimits {
    static let maxEntries = 64
    static let maxKeyLength = 128
    static let maxValueLength = 8 * 1024
    static let maxTotalSize = 64 * 1024
    static let reservedPrefix = "trevrpc-"
}

/// Lowercases the keys and validates the result; throws `INVALID_ARGUMENT` for metadata that
/// breaks the protocol's rules.
func normalizeMetadata(_ metadata: Metadata) throws(RPCError) -> Metadata {
    guard !metadata.isEmpty else { return [:] }
    var normalized: Metadata = [:]
    for (key, value) in metadata {
        normalized[key.lowercased()] = value
    }
    try validateMetadata(normalized, code: .invalidArgument)
    return normalized
}

/// Throws an error with `code` unless `metadata` keeps the protocol's rules.
func validateMetadata(_ metadata: Metadata, code: Code) throws(RPCError) {
    guard metadata.count <= MetadataLimits.maxEntries else {
        throw RPCError(code, "metadata has \(metadata.count) entries, maximum is \(MetadataLimits.maxEntries)")
    }
    var total = 0
    for (key, value) in metadata {
        try validateKey(key, code: code)
        guard value.count <= MetadataLimits.maxValueLength else {
            throw RPCError(
                code, "metadata value \"\(key)\" is \(value.count) bytes, maximum is \(MetadataLimits.maxValueLength)")
        }
        total += key.utf8.count + value.count
    }
    guard total <= MetadataLimits.maxTotalSize else {
        throw RPCError(code, "metadata is \(total) bytes, maximum is \(MetadataLimits.maxTotalSize)")
    }
}

private func validateKey(_ key: String, code: Code) throws(RPCError) {
    guard !key.isEmpty else { throw RPCError(code, "metadata key is empty") }
    let length = key.utf8.count
    guard length <= MetadataLimits.maxKeyLength else {
        throw RPCError(code, "metadata key \"\(key)\" is \(length) bytes, maximum is \(MetadataLimits.maxKeyLength)")
    }
    guard !key.hasPrefix(MetadataLimits.reservedPrefix) else {
        throw RPCError(code, "metadata key \"\(key)\" uses reserved prefix \"\(MetadataLimits.reservedPrefix)\"")
    }
    for byte in key.utf8 {
        switch byte {
        case UInt8(ascii: "a")...UInt8(ascii: "z"), UInt8(ascii: "0")...UInt8(ascii: "9"),
            UInt8(ascii: "."), UInt8(ascii: "_"), UInt8(ascii: "-"):
            continue
        default:
            throw RPCError(
                code, "metadata key \"\(key)\" must use lowercase ASCII letters, digits, '.', '_' or '-'")
        }
    }
}
