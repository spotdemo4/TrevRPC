// The protocol's control messages: REQUEST, HEADERS, ANSWER and STATUS payloads, and what they
// carry. See wiki/Protocol-and-Wire-Format.md.

/// How many messages a method takes and returns.
public enum MethodKind: UInt64, Sendable, Hashable {
    case unary = 0
    case clientStreaming = 1
    case serverStreaming = 2
    case bidiStreaming = 3

    /// Whether the client sends any number of request messages.
    var streamsRequests: Bool { self == .clientStreaming || self == .bidiStreaming }
    /// Whether the server sends any number of response messages.
    var streamsResponses: Bool { self == .serverStreaming || self == .bidiStreaming }
}

/// `RpcRequest.stream_compression`.
enum StreamCompressionMode: UInt64 {
    case none = 0
    case enabled = 1
    case optimistic = 2
}

/// A dictionary's ID and fingerprint, as negotiation names it.
struct DictionaryInfo: Hashable {
    var id: UInt32
    var fingerprint: [UInt8] = []

    func encode() -> [UInt8] {
        var out = ProtoWriter()
        out.varintField(1, UInt64(id))
        if !fingerprint.isEmpty {
            out.lengthField(2, fingerprint)
        }
        return out.bytes
    }
}

/// `RpcRequest.connection_metadata`: an offer of a set with its entries, or a reference to one the
/// server confirmed without them.
struct ConnectionMetadataField: Hashable {
    var id: UInt32
    var metadata: Metadata = [:]

    func encode() -> [UInt8] {
        var out = ProtoWriter()
        out.varintField(1, UInt64(id))
        out.mapField(2, metadata)
        return out.bytes
    }
}

/// `RpcPriority`: a call's priority, with the meaning of RFC 9218's urgency (0, most urgent, to 7)
/// and incremental parameters.
struct RpcPriority: Hashable {
    var urgency: UInt32 = 3
    var incremental = false

    func encode() -> [UInt8] {
        var out = ProtoWriter()
        // A sender writes the urgency even when it is zero, which proto3 would leave out.
        out.explicitVarintField(1, UInt64(urgency))
        out.boolField(2, incremental)
        return out.bytes
    }

    /// Reads a PRIORITY_UPDATE payload or `RpcRequest.priority`: an absent urgency is 3, urgencies
    /// above 7 count as 7, and an absent incremental is false.
    static func decode(_ data: [UInt8]) throws(WireError) -> RpcPriority {
        var priority = RpcPriority()
        var reader = ProtoReader(data)
        while let field = try reader.next() {
            switch field.number {
            case 1: priority.urgency = min(try field.value.uint32(), 7)
            case 2: priority.incremental = try field.value.bool()
            default: break
            }
        }
        return priority
    }
}

/// The REQUEST payload.
struct RpcRequest: Hashable {
    var method: String
    var metadata: Metadata = [:]
    var kind: MethodKind = .unary
    var timeoutNanos: UInt64 = 0
    var datagramFlow: UInt64 = 0
    var acceptDictionaries: [UInt32] = []
    var dictionaryQuery: [DictionaryInfo] = []
    var streamCompression: StreamCompressionMode = .none
    var connectionMetadata: ConnectionMetadataField?
    var priority: RpcPriority?
    var messageStreams = false
    var fieldCompression = false

    func encode() -> [UInt8] {
        var out = ProtoWriter()
        out.stringField(1, method)
        out.mapField(2, metadata)
        out.varintField(3, kind.rawValue)
        out.varintField(4, timeoutNanos)
        out.varintField(5, datagramFlow)
        if !acceptDictionaries.isEmpty {
            var packed = ProtoWriter()
            for id in acceptDictionaries { packed.uvarint(UInt64(id)) }
            out.lengthField(6, packed.bytes)
        }
        for info in dictionaryQuery {
            out.lengthField(7, info.encode())
        }
        out.varintField(8, streamCompression.rawValue)
        if let connectionMetadata {
            out.lengthField(9, connectionMetadata.encode())
        }
        if let priority {
            out.lengthField(10, priority.encode())
        }
        out.boolField(11, messageStreams)
        out.boolField(12, fieldCompression)
        return out.bytes
    }
}

/// The HEADERS payload.
struct RpcHeaders: Hashable {
    var metadata: Metadata

    static func decode(_ data: [UInt8]) throws(WireError) -> RpcHeaders {
        var metadata: Metadata = [:]
        var reader = ProtoReader(data)
        while let field = try reader.next() {
            if field.number == 1 {
                try field.value.mapEntry(into: &metadata)
            }
        }
        return RpcHeaders(metadata: metadata)
    }
}

/// The STATUS payload.
struct RpcStatus: Hashable {
    var code: UInt32 = 0
    var message = ""
    var metadata: Metadata = [:]
    var refusedStreamCompression = false
    var details: [StatusDetail] = []

    static func decode(_ data: [UInt8]) throws(WireError) -> RpcStatus {
        var status = RpcStatus()
        var reader = ProtoReader(data)
        while let field = try reader.next() {
            switch field.number {
            case 1: status.code = try field.value.uint32()
            case 2: status.message = try field.value.string()
            case 3: try field.value.mapEntry(into: &status.metadata)
            case 4: status.refusedStreamCompression = try field.value.bool()
            case 5:
                var detail = StatusDetail(type: "", value: [])
                var detailReader = ProtoReader(try field.value.bytes())
                while let detailField = try detailReader.next() {
                    switch detailField.number {
                    case 1: detail.type = try detailField.value.string()
                    case 2: detail.value = try detailField.value.bytes()
                    default: break
                    }
                }
                status.details.append(detail)
            default: break
            }
        }
        return status
    }
}

/// The ANSWER payload.
struct RpcAnswer: Hashable {
    var dictionaries: [DictionaryInfo] = []
    var streamCompression = false
    var connectionMetadata: UInt32 = 0
    var messageStreams = false
    var fieldCompression = false

    static func decode(_ data: [UInt8]) throws(WireError) -> RpcAnswer {
        var answer = RpcAnswer()
        var reader = ProtoReader(data)
        while let field = try reader.next() {
            switch field.number {
            case 1:
                var info = DictionaryInfo(id: 0)
                var infoReader = ProtoReader(try field.value.bytes())
                while let infoField = try infoReader.next() {
                    switch infoField.number {
                    case 1: info.id = try infoField.value.uint32()
                    case 2: info.fingerprint = try infoField.value.bytes()
                    default: break
                    }
                }
                answer.dictionaries.append(info)
            case 2: answer.streamCompression = try field.value.bool()
            case 3: answer.connectionMetadata = try field.value.uint32()
            case 4: answer.messageStreams = try field.value.bool()
            case 5: answer.fieldCompression = try field.value.bool()
            default: break
            }
        }
        return answer
    }
}
