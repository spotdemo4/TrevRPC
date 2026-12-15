// Request validation: the hook a channel checks request messages with before it sends them.

public import SwiftProtobuf
internal import Synchronization

/// An encoded `FileDescriptorSet`: the descriptors of a proto file and of every file it imports.
///
/// protoc-gen-trevrpc-swift embeds one in the client of each proto file that imports
/// `buf/validate/validate.proto`, directly or through other files, and gives it to the file's
/// ``MethodDescriptor``s, so that a ``RequestValidator`` such as `TrevRPCProtoValidate`'s finds the
/// `buf.validate` rules of their request types: swift-protobuf keeps no descriptors at run time.
///
/// It is a class so that validators can cache what they build from it by its identity: each
/// generated file holds one instance, decoded the first time one of its methods is used.
public final class DescriptorSet: Sendable {
    /// The encoded `google.protobuf.FileDescriptorSet`.
    public let bytes: [UInt8]

    /// A descriptor set of encoded `FileDescriptorSet` bytes.
    public init(_ bytes: [UInt8]) {
        self.bytes = bytes
    }

    /// A descriptor set of base64-encoded `FileDescriptorSet` bytes, as generated code embeds it.
    /// Text that is not base64 is a programming error, which traps.
    public convenience init(base64: StaticString) {
        let text = base64.withUTF8Buffer { Array($0) }
        guard let bytes = decodeBase64(text) else {
            preconditionFailure("DescriptorSet(base64:): the text is not base64")
        }
        self.init(bytes)
    }
}

/// A request message type, as a ``RequestValidator`` is asked to check it.
public struct RequestType: Sendable {
    /// The generated message type, such as `Example_V1_CreateUserRequest`.
    public let messageType: any SwiftProtobuf.Message.Type
    /// The descriptors of the proto file that declares the method sending it and of the files that
    /// file imports, if the method's descriptor carries them: generated method descriptors do when
    /// one of those files is `buf/validate/validate.proto`.
    public let descriptorSet: DescriptorSet?

    public init(messageType: any SwiftProtobuf.Message.Type, descriptorSet: DescriptorSet?) {
        self.messageType = messageType
        self.descriptorSet = descriptorSet
    }

    /// The message type's protobuf full name, such as `example.v1.CreateUserRequest`.
    public var name: String {
        messageType.protoMessageName
    }
}

/// Checks one request message, given as the message and its encoding. It returns if the message
/// is valid, and otherwise throws the ``RPCError`` its call fails with: normally
/// ``Code/invalidArgument``, with details that say why.
public typealias ValidateFunc =
    @Sendable (_ message: any SwiftProtobuf.Message, _ encoded: [UInt8]) throws(RPCError)
    -> Void

/// Checks the request messages of a channel's calls before they are sent; see
/// ``ChannelOptions/validator``. `TrevRPCProtoValidate`'s `ProtoValidateValidator` implements it with
/// `buf.validate` rules.
public protocol RequestValidator: Sendable {
    /// The function that checks request messages of `request`'s type, or `nil` when they never need
    /// checking, which costs their calls nothing. A channel asks once per message type, the first
    /// time a call sends it, and reuses the answer.
    ///
    /// Throwing means the type's rules cannot be enforced: every call sending it then fails with
    /// the error thrown, normally ``Code/internal``, rather than sending an unchecked request.
    func validateFunc(for request: RequestType) throws(RPCError) -> ValidateFunc?
}

/// Checks single messages with a ``RequestValidator``, as a channel configured with one checks the
/// requests its calls send. It asks the validator for each message type's function once and reuses
/// it, so it is meant to be built once and shared; it is safe to use from any number of tasks.
///
/// Tests use it to assert that a request would be rejected, without a server:
///
/// ```swift
/// let checker = MessageValidator(ProtoValidateValidator())
/// #expect(throws: RPCError.self) { try checker.validate(CreateUserRequest(), for: Users.create) }
/// ```
public final class MessageValidator: Sendable {
    private let validator: any RequestValidator
    /// Each message type's function, `nil` for a type that needs no checking.
    private let compiled = Mutex<[ObjectIdentifier: ValidateFunc?]>([:])

    public init(_ validator: any RequestValidator) {
        self.validator = validator
    }

    /// Checks `request` as a call of `method` checks it, and throws the ``RPCError`` the call would
    /// fail with: the one the validator's function threw, or for a type whose rules cannot be
    /// enforced, the one the validator threw for the type. A type the validator does not check is
    /// never invalid.
    public func validate<Request, Response>(
        _ request: Request, for method: MethodDescriptor<Request, Response>
    ) throws(RPCError) {
        guard let validate = validateFunc(for: method) else { return }
        try validate(request, try serialize(request))
    }

    /// The function that checks the requests of `method`'s type, asked of the validator the first
    /// time the type is seen.
    func validateFunc<Request, Response>(for method: MethodDescriptor<Request, Response>) -> ValidateFunc? {
        let key = ObjectIdentifier(Request.self)
        if let cached = compiled.withLock({ $0[key] }) {
            return cached
        }
        let request = RequestType(messageType: Request.self, descriptorSet: method.descriptorSet)
        let fresh: ValidateFunc?
        do throws(RPCError) {
            fresh = try validator.validateFunc(for: request)
        } catch {
            // Fails closed: a type whose rules cannot be enforced is never sent.
            fresh = { _, _ throws(RPCError) in throw error }
        }
        // Two calls that race here may both ask the validator; the first answer stored wins.
        return compiled.withLock { cache in
            if let raced = cache[key] {
                return raced
            }
            cache[key] = .some(fresh)
            return fresh
        }
    }
}

/// The bytes of standard base64 text with its padding, as RFC 4648 §4 encodes them; `nil` for text
/// that is not.
func decodeBase64(_ text: [UInt8]) -> [UInt8]? {
    guard text.count % 4 == 0 else { return nil }
    var out: [UInt8] = []
    out.reserveCapacity(text.count / 4 * 3)
    var index = 0
    while index < text.count {
        let last = index + 4 == text.count
        var quad: UInt32 = 0
        var padding = 0
        for offset in 0..<4 {
            let char = text[index + offset]
            let value: UInt8
            switch char {
            case UInt8(ascii: "A")...UInt8(ascii: "Z"): value = char - UInt8(ascii: "A")
            case UInt8(ascii: "a")...UInt8(ascii: "z"): value = char - UInt8(ascii: "a") + 26
            case UInt8(ascii: "0")...UInt8(ascii: "9"): value = char - UInt8(ascii: "0") + 52
            case UInt8(ascii: "+"): value = 62
            case UInt8(ascii: "/"): value = 63
            // Padding only ends the text, and only its last one or two characters.
            case UInt8(ascii: "=") where last && offset >= 2:
                padding += 1
                value = 0
            default: return nil
            }
            // A character after padding.
            if padding > 0 && char != UInt8(ascii: "=") { return nil }
            quad = quad << 6 | UInt32(value)
        }
        out.append(UInt8(truncatingIfNeeded: quad >> 16))
        if padding < 2 { out.append(UInt8(truncatingIfNeeded: quad >> 8)) }
        if padding < 1 { out.append(UInt8(truncatingIfNeeded: quad)) }
        index += 4
    }
    return out
}
