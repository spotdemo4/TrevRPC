// Status codes, and the error that carries a call's non-OK status.

public import SwiftProtobuf

/// Canonical status codes, numbered as gRPC's.
public enum Code: UInt32, Sendable, Hashable, CaseIterable, CustomStringConvertible {
    case ok = 0
    case cancelled = 1
    case unknown = 2
    case invalidArgument = 3
    case deadlineExceeded = 4
    case notFound = 5
    case alreadyExists = 6
    case permissionDenied = 7
    case resourceExhausted = 8
    case failedPrecondition = 9
    case aborted = 10
    case outOfRange = 11
    case unimplemented = 12
    case `internal` = 13
    case unavailable = 14
    case dataLoss = 15
    case unauthenticated = 16

    /// The code numbered `value`; unknown numbers are ``unknown``.
    public init(number value: UInt32) {
        self = Code(rawValue: value) ?? .unknown
    }

    public var description: String {
        switch self {
        case .ok: "OK"
        case .cancelled: "CANCELLED"
        case .unknown: "UNKNOWN"
        case .invalidArgument: "INVALID_ARGUMENT"
        case .deadlineExceeded: "DEADLINE_EXCEEDED"
        case .notFound: "NOT_FOUND"
        case .alreadyExists: "ALREADY_EXISTS"
        case .permissionDenied: "PERMISSION_DENIED"
        case .resourceExhausted: "RESOURCE_EXHAUSTED"
        case .failedPrecondition: "FAILED_PRECONDITION"
        case .aborted: "ABORTED"
        case .outOfRange: "OUT_OF_RANGE"
        case .unimplemented: "UNIMPLEMENTED"
        case .internal: "INTERNAL"
        case .unavailable: "UNAVAILABLE"
        case .dataLoss: "DATA_LOSS"
        case .unauthenticated: "UNAUTHENTICATED"
        }
    }
}

/// A status detail: an encoded protobuf message and its full name, such as
/// `buf.validate.Violations`, without a `type.googleapis.com/` prefix.
public struct StatusDetail: Sendable, Hashable {
    public var type: String
    public var value: [UInt8]

    public init(type: String, value: [UInt8]) {
        self.type = type
        self.value = value
    }
}

/// A call's final OK status, with its trailing metadata.
public struct Status: Sendable, Hashable {
    public var message: String
    public var metadata: Metadata

    public init(message: String = "", metadata: Metadata = [:]) {
        self.message = message
        self.metadata = metadata
    }
}

/// A call's non-OK status: its code, message, trailing metadata and details.
public struct RPCError: Error, Sendable, Hashable, CustomStringConvertible {
    public var code: Code
    public var message: String
    public var metadata: Metadata
    public var details: [StatusDetail]

    public init(_ code: Code, _ message: String = "", metadata: Metadata = [:], details: [StatusDetail] = []) {
        self.code = code
        self.message = message
        self.metadata = metadata
        self.details = details
    }

    public var description: String {
        message.isEmpty ? code.description : "\(code): \(message)"
    }

    /// How long the server told the client to wait before it retries, in seconds, from the status's
    /// `google.rpc.RetryInfo` detail; `nil` when there is none. A detail that does not decode, or
    /// holds a negative or invalid `google.protobuf.Duration`, is ignored.
    public var retryDelay: Duration? {
        for detail in details where detail.type == "google.rpc.RetryInfo" {
            if let delay = Self.retryDelay(detail.value) {
                return delay
            }
        }
        return nil
    }

    /// Decodes the details whose type is the full name of `type`, such as `buf.validate.Violations`.
    public func details<M: SwiftProtobuf.Message & _ProtoNameProviding>(_ type: M.Type) throws -> [M] {
        try details.filter { $0.type == M.protoMessageName }.map { try M(serializedBytes: $0.value) }
    }

    /// The call's error for any error that ended a step of it.
    static func wrap(_ error: any Error) -> RPCError {
        if let error = error as? RPCError {
            return error
        }
        if error is CancellationError {
            return RPCError(.cancelled, "call cancelled")
        }
        return RPCError(.internal, String(describing: error))
    }

    private static let maxDurationSeconds: Int64 = 315_576_000_000

    /// The `retry_delay` of an encoded `google.rpc.RetryInfo`.
    static func retryDelay(_ data: [UInt8]) -> Duration? {
        do {
            var duration: [UInt8] = []
            var fields = ProtoReader(data)
            while let field = try fields.next() {
                if field.number == 1, case .bytes(let value) = field.value {
                    duration = Array(value)
                }
            }
            var seconds: Int64 = 0
            var nanos: Int64 = 0
            var durationFields = ProtoReader(duration)
            while let field = try durationFields.next() {
                guard case .varint(let value) = field.value else { continue }
                switch field.number {
                case 1: seconds = Int64(bitPattern: value)
                case 2:
                    // An int32 is sign-extended to 64 bits; anything outside its range is invalid.
                    let signed = Int64(bitPattern: value)
                    nanos = Int64(Int32.min)...Int64(Int32.max) ~= signed ? signed : Int64.max
                default: break
                }
            }
            guard -maxDurationSeconds...maxDurationSeconds ~= seconds,
                -999_999_999...999_999_999 ~= nanos,
                seconds >= 0, nanos >= 0
            else {
                return nil
            }
            return .seconds(seconds) + .nanoseconds(nanos)
        } catch {
            return nil
        }
    }
}
