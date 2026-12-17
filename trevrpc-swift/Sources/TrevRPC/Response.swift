// The response stream's grammar: `[ANSWER] [HEADERS] MESSAGE* [DATAGRAM_COUNT] [STREAM_COUNT] STATUS`.

/// Reads a call's response frames in order, and rejects the frames the grammar does not allow with
/// `INTERNAL`.
struct ResponseGrammar {
    private let kind: MethodKind
    private let connectionMetadata: CallConnectionMetadata
    private let compression: CallCompression
    private let maxFrameSize: Int
    private var seen = false
    private var answered = false
    private var counted = false
    private var streamCounted = false

    /// The response headers, empty when the server sent none, once they, a message or STATUS
    /// arrived.
    private(set) var headers: Metadata?
    private(set) var messages = 0
    private(set) var status: RpcStatus?
    /// The ANSWER, once it arrived.
    private(set) var answer: RpcAnswer?
    /// The datagrams and message streams the server sent, from DATAGRAM_COUNT and STREAM_COUNT.
    private(set) var datagramCount: UInt64 = 0
    private(set) var streamCount: UInt64 = 0

    init(
        kind: MethodKind, connectionMetadata: CallConnectionMetadata, compression: CallCompression, maxFrameSize: Int
    ) {
        self.kind = kind
        self.connectionMetadata = connectionMetadata
        self.compression = compression
        self.maxFrameSize = maxFrameSize
    }

    /// Takes one known frame; returns a message's payload, decompressed.
    mutating func handle(_ frame: Frame) throws(RPCError) -> [UInt8]? {
        guard status == nil else {
            throw RPCError(.internal, "frame of type \(frame.type.rawValue) after STATUS")
        }
        do {
            switch frame.type {
            case .message, .zstdMessage, .zstdStreamMessage, .fieldMessage, .zstdFieldMessage:
                if streamCounted { throw RPCError(.internal, "MESSAGE after STREAM_COUNT") }
                if counted { throw RPCError(.internal, "MESSAGE after DATAGRAM_COUNT") }
                if headers == nil { headers = [:] }
                messages += 1
                if messages > 1 && !kind.streamsResponses {
                    throw RPCError(.internal, "more than one response message")
                }
                seen = true
                return try compression.decode(frame, maxSize: maxFrameSize)
            case .status:
                let decoded = try RpcStatus.decode(frame.payload)
                try validateMetadata(decoded.metadata, code: .internal)
                if headers == nil { headers = [:] }
                status = decoded
            case .headers:
                if streamCounted { throw RPCError(.internal, "HEADERS after STREAM_COUNT") }
                if counted { throw RPCError(.internal, "HEADERS after DATAGRAM_COUNT") }
                if headers != nil { throw RPCError(.internal, "HEADERS after a message or HEADERS") }
                let decoded = try RpcHeaders.decode(frame.payload)
                try validateMetadata(decoded.metadata, code: .internal)
                seen = true
                headers = decoded.metadata
            case .answer:
                if seen || answered { throw RPCError(.internal, "ANSWER after another frame") }
                let answer = try RpcAnswer.decode(frame.payload)
                answered = true
                self.answer = answer
                compression.learn(answer)
                connectionMetadata.learn(answer)
            case .datagramCount:
                if streamCounted { throw RPCError(.internal, "DATAGRAM_COUNT after STREAM_COUNT") }
                if counted { throw RPCError(.internal, "second DATAGRAM_COUNT") }
                datagramCount = try Self.count(frame.payload, "DATAGRAM_COUNT")
                counted = true
                seen = true
            case .streamCount:
                if streamCounted { throw RPCError(.internal, "second STREAM_COUNT") }
                streamCount = try Self.count(frame.payload, "STREAM_COUNT")
                streamCounted = true
                seen = true
            case .request, .priorityUpdate:
                throw RPCError(.internal, "frame of type \(frame.type.rawValue) on a response")
            }
        } catch let error as WireError {
            throw RPCError(.internal, "malformed frame of type \(frame.type.rawValue): \(error)")
        } catch let error as RPCError {
            throw error
        } catch {
            throw RPCError.wrap(error)
        }
        return nil
    }

    /// The call's outcome, once STATUS arrived.
    func outcome() -> Result<Status, RPCError> {
        guard let status else { return .failure(RPCError(.internal, "response stream ended before STATUS")) }
        let code = Code(number: status.code)
        guard code == .ok else {
            return .failure(RPCError(code, status.message, metadata: status.metadata, details: status.details))
        }
        if !kind.streamsResponses && messages != 1 {
            return .failure(RPCError(.internal, "OK status without a response message"))
        }
        return .success(Status(message: status.message, metadata: status.metadata))
    }

    /// The count a DATAGRAM_COUNT or STREAM_COUNT frame carries: exactly one varint.
    private static func count(_ payload: [UInt8], _ name: String) throws(RPCError) -> UInt64 {
        guard let (count, end) = Varint.decode(payload, at: 0), end == payload.count else {
            throw RPCError(.internal, "malformed \(name)")
        }
        return count
    }
}
