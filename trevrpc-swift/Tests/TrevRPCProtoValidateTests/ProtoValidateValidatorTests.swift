// ProtoValidateValidator on the interop client's ValidatedEcho and ValidationBench methods, whose
// descriptors protoc-gen-trevrpc-swift embeds, and on descriptor sets edited to break their rules.

import SwiftProtobuf
import Testing
import TrevRPC
import TrevRPCProtoValidate

@testable import TrevRPCInterop

typealias Validated = Trevrpc_Interop_V1_ValidatedEcho
typealias Bench = Trevrpc_Interop_V1_ValidationBench

func validated(_ message: String) -> ValidatedRequest {
    var request = ValidatedRequest()
    request.message = message
    return request
}

/// A StandardBenchRequest that keeps every rule.
func standardRequest() -> Trevrpc_Interop_V1_StandardBenchRequest {
    var request = Trevrpc_Interop_V1_StandardBenchRequest()
    request.requestID = "8f14e45f-ceea-467f-a0e8-ef1c4f6a5d43"
    request.email = "user@example.com"
    request.region = "eu-west-1"
    request.quantity = 3
    request.tags = ["a", "b"]
    request.startMs = 1
    request.endMs = 2
    return request
}

/// The one violation of `error`'s `buf.validate.Violations` details, which must have one.
func onlyViolation(_ error: RPCError?) throws -> Buf_Validate_Violation {
    let error = try #require(error)
    #expect(error.code == .invalidArgument)
    let violations = try error.details(Buf_Validate_Violations.self).flatMap(\.violations)
    try #require(violations.count == 1)
    return violations[0]
}

/// `ValidatedRequest`'s descriptor set with the CEL expression of its message rule replaced by
/// `expression`.
func validatedRequestRule(_ expression: String) throws -> DescriptorSet {
    let original = try #require(Validated.unary.descriptorSet)
    var set = try Google_Protobuf_FileDescriptorSet(
        serializedBytes: original.bytes, extensions: Buf_Validate_Validate_Extensions)
    let file = try #require(set.file.firstIndex { $0.name == "validated.proto" })
    let message = try #require(set.file[file].messageType.firstIndex { $0.name == "ValidatedRequest" })
    set.file[file].messageType[message].options.Buf_Validate_message.cel[0].expression = expression
    return DescriptorSet(try set.serializedBytes())
}

@Suite struct ProtoValidateValidatorTests {
    let checker = MessageValidator(ProtoValidateValidator())

    @Test func aValidRequestPasses() throws {
        try checker.validate(validated("hello"), for: Validated.unary)
        try checker.validate(standardRequest(), for: Bench.standardUnary)
    }

    @Test func aStandardRuleFailsWithItsViolation() throws {
        let error = #expect(throws: RPCError.self) { try checker.validate(validated(""), for: Validated.unary) }
        #expect(error?.message == "validation error: message: must be at least 1 characters")
        let violation = try onlyViolation(error)
        #expect(violation.ruleID == "string.min_len")
        #expect(violation.field.elements.map(\.fieldName) == ["message"])
        #expect(violation.rule.elements.map(\.fieldName) == ["string", "min_len"])
    }

    @Test func aCELRuleFailsWithItsViolation() throws {
        let error = #expect(throws: RPCError.self) {
            try checker.validate(validated("forbidden"), for: Validated.clientStream)
        }
        #expect(error?.message == "validation error: message must not be \"forbidden\"")
        let violation = try onlyViolation(error)
        #expect(violation.ruleID == "message.not_forbidden")
        #expect(violation.field.elements.isEmpty)
    }

    @Test func manyViolationsFailWithAStatusThatNamesTheFirstAndListsAHundred() throws {
        var request = standardRequest()
        request.tags = Array(repeating: "", count: 200)
        let error = try #require(
            #expect(throws: RPCError.self) { try checker.validate(request, for: Bench.standardUnary) })
        #expect(error.code == .invalidArgument)
        #expect(error.message.hasPrefix("validation error: tags: "))
        #expect(error.message.hasSuffix(" (and 200 more)"))
        let violations = try error.details(Buf_Validate_Violations.self).flatMap(\.violations)
        #expect(violations.count == ProtoValidateValidator.maxDetailViolations)
    }

    @Test func requestTypesWithoutRulesAreNotChecked() throws {
        let validator = ProtoValidateValidator()
        // In a file that imports the rules, without any of its own.
        #expect(
            try validator.validateFunc(
                for: RequestType(
                    messageType: Trevrpc_Interop_V1_BenchRequest.self, descriptorSet: Bench.unary.descriptorSet))
                == nil)
        // A method without descriptors.
        #expect(Trevrpc_Interop_V1_Echo.unary.descriptorSet == nil)
        #expect(try validator.validateFunc(for: RequestType(messageType: EchoRequest.self, descriptorSet: nil)) == nil)
    }

    @Test func aTypeTheDescriptorsLackFailsEveryCall() throws {
        // live_bench.proto, which validated.proto does not import.
        let request = RequestType(
            messageType: Trevrpc_Interop_V1_LiveRequest.self, descriptorSet: Validated.unary.descriptorSet)
        let error = #expect(throws: RPCError.self) { try ProtoValidateValidator().validateFunc(for: request) }
        #expect(error?.code == .internal)
        #expect(error?.message.hasPrefix("cannot validate trevrpc.interop.v1.LiveRequest: ") == true)
    }

    @Test func descriptorsThatDoNotDecodeFailEveryCall() throws {
        let request = RequestType(messageType: ValidatedRequest.self, descriptorSet: DescriptorSet([0xFF]))
        let error = #expect(throws: RPCError.self) { try ProtoValidateValidator().validateFunc(for: request) }
        #expect(error?.code == .internal)
        #expect(error?.message.hasPrefix("invalid descriptor set: ") == true)
    }

    @Test func aRuleThatCannotCompileFailsEveryCall() throws {
        let request = RequestType(
            messageType: ValidatedRequest.self, descriptorSet: try validatedRequestRule("this.nope != ''"))
        let error = #expect(throws: RPCError.self) { try ProtoValidateValidator().validateFunc(for: request) }
        #expect(error?.code == .internal)
        #expect(error?.message.hasPrefix("cannot validate trevrpc.interop.v1.ValidatedRequest: ") == true)
    }

    @Test func aRuleThatCannotBeEvaluatedForAMessageFailsIt() throws {
        // A division by the message's length, which the empty message's check cannot evaluate: the
        // type is still checked, and fails only the messages it cannot be evaluated for.
        let descriptors = try validatedRequestRule("100 / size(this.message) > 1")
        let validate = try #require(
            try ProtoValidateValidator().validateFunc(
                for: RequestType(messageType: ValidatedRequest.self, descriptorSet: descriptors)))
        let valid = validated("hello")
        try validate(valid, try valid.serializedBytes())
        let error = #expect(throws: RPCError.self) { try validate(validated(""), []) }
        #expect(error?.code == .internal)
        #expect(error?.message.hasPrefix("request validation failed: ") == true)
    }

    @Test func concurrentFirstChecksOfAFreshValidatorAgree() async throws {
        // Many tasks check the same types at once from their first call: one validator parses the
        // descriptor sets and compiles the types while the others race it, and the compiled rules
        // are shared by every task that checks them.
        let checker = MessageValidator(ProtoValidateValidator())
        let outcomes = await withTaskGroup(of: [Bool].self) { group in
            for task in 0..<32 {
                group.addTask {
                    (0..<50).map { round in
                        let valid = (task + round) % 2 == 0
                        do throws(RPCError) {
                            if round % 3 == 0 {
                                try checker.validate(validated(valid ? "hello" : ""), for: Validated.unary)
                            } else {
                                var request = standardRequest()
                                if !valid { request.quantity = 0 }
                                try checker.validate(request, for: Bench.standardUnary)
                            }
                            return valid
                        } catch {
                            return !valid && error.code == .invalidArgument
                        }
                    }
                }
            }
            return await group.reduce(into: []) { $0 += $1 }
        }
        #expect(outcomes.count == 32 * 50)
        #expect(outcomes.allSatisfy { $0 })
    }

    @Test func aChannelWithTheValidatorRejectsABrokenRequestBeforeSendingIt() async throws {
        // Nothing listens on the address: a request that got as far as connecting would fail with
        // UNAVAILABLE.
        let channel = try Channel(
            address: "127.0.0.1:1", dialer: NoDialer(),
            options: ChannelOptions(validator: ProtoValidateValidator()))
        let client = Trevrpc_Interop_V1_ValidatedEchoClient(channel)
        let error = await #expect(throws: RPCError.self) { try await client.unary(validated("")) }
        #expect(try onlyViolation(error).ruleID == "string.min_len")
    }
}

/// A dialer that never connects.
struct NoDialer: Dialer {
    func connect(to target: DialTarget) async throws -> any ClientConnection {
        throw RPCError(.unavailable, "no server")
    }
}
