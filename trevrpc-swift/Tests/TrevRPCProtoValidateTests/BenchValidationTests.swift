// The requests of the load benchmark's validation scenarios against the rules they are checked
// against with --client-validation on, as the Python client's tests check its own.

import SwiftProtobuf
import Testing
import TrevRPC
import TrevRPCProtoValidate

@testable import TrevRPCInterop

typealias StandardBenchRequest = Trevrpc_Interop_V1_StandardBenchRequest
typealias CelBenchRequest = Trevrpc_Interop_V1_CelBenchRequest

@Suite struct BenchValidationTests {
    let checker = MessageValidator(ProtoValidateValidator())

    func check<Request: BenchRequestFields>(_ request: Request, on name: String) throws(RPCError) {
        try checker.validate(request, for: validationMethod(Request.self, name, .unary))
    }

    @Test func theRequestsOfEveryRuleSetHaveOneEncoding() throws {
        let encodings: Set<[UInt8]> = [
            try benchRequest(BenchRequest.self, "hello").serializedBytes(),
            try benchRequest(StandardBenchRequest.self, "hello").serializedBytes(),
            try benchRequest(CelBenchRequest.self, "hello").serializedBytes(),
        ]
        #expect(encodings.count == 1)
    }

    @Test func theRequestsKeepTheRulesOfEveryRuleSet() throws {
        let message = String(repeating: "x", count: 1024)
        try check(benchRequest(BenchRequest.self, message), on: "Unary")
        try check(benchRequest(StandardBenchRequest.self, message), on: "StandardUnary")
        try check(benchRequest(CelBenchRequest.self, message), on: "CelUnary")
    }

    @Test func theRulesOfEachRequestTypeAreItsOwn() throws {
        // No rules: nothing to break.
        var plain = benchRequest(BenchRequest.self, "x")
        plain.quantity = 0
        try check(plain, on: "Unary")
        var standard = benchRequest(StandardBenchRequest.self, "x")
        standard.quantity = 0
        #expect(throws: RPCError.self) { try check(standard, on: "StandardUnary") }
        var cel = benchRequest(CelBenchRequest.self, "x")
        cel.quantity = 0
        #expect(throws: RPCError.self) { try check(cel, on: "CelUnary") }
        // Only the CEL rule set compares the window's ends.
        standard = benchRequest(StandardBenchRequest.self, "x")
        cel = benchRequest(CelBenchRequest.self, "x")
        standard.endMs = standard.startMs
        cel.endMs = cel.startMs
        try check(standard, on: "StandardUnary")
        let error = #expect(throws: RPCError.self) { try check(cel, on: "CelUnary") }
        #expect(error?.code == .invalidArgument)
    }
}
