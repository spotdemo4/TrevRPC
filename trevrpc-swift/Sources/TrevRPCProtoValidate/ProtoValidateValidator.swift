// protovalidate request validation for TrevRPC channels, on protovalidate-swift.

internal import ProtoValidate
internal import Synchronization
public import TrevRPC

/// A ``TrevRPC/RequestValidator`` that checks request messages against their `buf.validate` rules
/// with [protovalidate-swift](https://trev.zip/llc/protovalidate-swift), CEL rules included, before
/// a channel sends them:
///
/// ```swift
/// let channel = try Channel(address: address, dialer: QUICDialer(),
///                           options: ChannelOptions(validator: ProtoValidateValidator()))
/// do {
///     _ = try await users.create(CreateUserRequest())
/// } catch let error as RPCError {
///     // INVALID_ARGUMENT, whether the client or a validating server rejected it.
///     for violations in try error.details(Buf_Validate_Violations.self) { print(violations) }
/// }
/// ```
///
/// The rules come from the descriptors protoc-gen-trevrpc-swift embeds in the method descriptors of
/// each proto file that imports `buf/validate/validate.proto`, directly or through other files (see
/// ``TrevRPC/MethodDescriptor/descriptorSet``). A method without them, such as one of a file that
/// imports no rules, is not checked: its request type cannot have any.
///
/// - A message that breaks its rules fails with `INVALID_ARGUMENT`, a message naming its first
///   violation, and a `buf.validate.Violations` detail listing up to ``maxDetailViolations`` of
///   them, as the Go and Rust servers fail it.
/// - A rule that cannot be evaluated for a message fails it with `INTERNAL`.
/// - A type whose rules cannot compile fails every call sending it with `INTERNAL`.
/// - A type without rules, directly or in a message it holds, is not checked and costs nothing.
///
/// Checking requests on the client saves a round trip, but it does not replace checking them on
/// the server, since clients can skip it. It checks a request's encoding, the bytes the call
/// sends, so it encodes nothing twice.
public final class ProtoValidateValidator: RequestValidator {
    /// How many violations the `buf.validate.Violations` detail of a broken request lists at most,
    /// so that a request breaking a rule on each of many items still fails with a status that fits
    /// a frame. The status message names the first violation and counts the rest.
    public static let maxDetailViolations = 100

    /// The protovalidate validator of each descriptor set seen, by its identity: each parses its
    /// descriptors once, and caches the rules it compiled for each type.
    private let validators = Mutex<[ObjectIdentifier: Entry]>([:])

    private struct Entry {
        /// Keeps the descriptor set alive, so that its identity is not reused.
        let descriptorSet: DescriptorSet
        let validator: Result<Validator, RPCError>
    }

    public init() {}

    public func validateFunc(for request: RequestType) throws(RPCError) -> ValidateFunc? {
        guard let descriptorSet = request.descriptorSet else { return nil }
        let typeName = request.name
        let validator = try validator(of: descriptorSet).get()
        let compiled: CompiledType
        do throws(CompilationError) {
            compiled = try validator.compile(typeName)
        } catch {
            throw RPCError(.internal, "cannot validate \(typeName): \(error.message)")
        }
        guard compiled.hasRules else { return nil }
        // Some rules compile only when a message reaches them, so an empty message, the empty
        // encoding, reaches them now: rules that cannot compile fail every call of the type, rather
        // than only the messages that reach them. A rule that only fails to evaluate for the empty
        // message's default values, such as a division by a field that is 0 by default, is left to
        // each message's own check.
        do {
            try compiled.validate([])
        } catch let error as CompilationError {
            throw RPCError(.internal, "cannot validate \(typeName): \(error.message)")
        } catch {}
        return { _, encoded throws(RPCError) in
            do {
                try compiled.validate(encoded)
            } catch let error as ValidationError {
                throw Self.status(error.violations)
            } catch let error as CompilationError {
                throw RPCError(.internal, "request validation failed: \(error.message)")
            } catch let error as RuntimeError {
                throw RPCError(.internal, "request validation failed: \(error.message)")
            } catch {
                throw RPCError(.internal, "request validation failed: \(error)")
            }
        }
    }

    /// The validator of `descriptorSet`, made the first time it is seen.
    private func validator(of descriptorSet: DescriptorSet) -> Result<Validator, RPCError> {
        let key = ObjectIdentifier(descriptorSet)
        if let entry = validators.withLock({ $0[key] }) {
            return entry.validator
        }
        // Parsed outside the lock: two calls that race here may both parse it, and the first stored
        // wins.
        let fresh: Result<Validator, RPCError>
        do {
            fresh = .success(try Validator(descriptorSet: descriptorSet.bytes))
        } catch {
            fresh = .failure(RPCError(.internal, "invalid descriptor set: \(error)"))
        }
        return validators.withLock { validators in
            if let raced = validators[key] {
                return raced.validator
            }
            validators[key] = Entry(descriptorSet: descriptorSet, validator: fresh)
            return fresh
        }
    }

    /// The status of a request that broke its rules: `INVALID_ARGUMENT`, with a message naming the
    /// first violation and counting the rest, and a `buf.validate.Violations` detail listing the
    /// first ``maxDetailViolations``, as protovalidatetrevrpc and trevrpc_violations build it.
    static func status(_ violations: [Violation]) -> RPCError {
        guard let first = violations.first else {
            return RPCError(.invalidArgument, "validation error")
        }
        var message = "validation error: \(format(first))"
        if violations.count > 1 {
            message += " (and \(violations.count - 1) more)"
        }
        let listed = Array(violations.prefix(maxDetailViolations))
        return RPCError(
            .invalidArgument, message,
            details: [StatusDetail(type: "buf.validate.Violations", value: Violation.encode(listed))])
    }

    /// A violation as protovalidate-go prints it: its field path, then its message, or its rule ID
    /// in brackets when it has no message.
    static func format(_ violation: Violation) -> String {
        guard violation.message.isEmpty else { return violation.description }
        // The description of a violation without a message is its field path and a separator.
        return "\(violation.description)[\(violation.ruleID.isEmpty ? "unknown" : violation.ruleID)]"
    }
}
