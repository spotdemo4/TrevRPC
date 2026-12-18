// The Swift interop client: runs the scenarios of interop/README.md against a server.
//
//     trevrpc-interop-swift client --addr <host:port> --ca <cert.pem> [--server-name localhost]
//                                  [--transport quic|tcp|auto] [--tcp-addr <host:port>]
//                                  [--expect-transport quic|qmux] [--dictionary <file>]
//                                  [--scenarios <name,...>] [--early-addr <host:port>]
//
// Prints `ok <name>`, `fail <name>: <reason>` or `skip <name>: <reason>` for each scenario, and
// exits 0 only if every scenario it ran passed. `--transport` picks native QUIC (`quic`), QMux over
// TLS on the server's TCP listener (`tcp`), or QUIC with a QMux fallback (`auto`).

import Foundation
import Logging
import SwiftProtobuf
import Synchronization
import TrevRPC
import TrevRPCNIOQUIC
import TrevRPCProtoValidate
import TrevRPCQMux

typealias EchoRequest = Trevrpc_Interop_V1_EchoRequest
typealias EchoResponse = Trevrpc_Interop_V1_EchoResponse
typealias EchoClient = Trevrpc_Interop_V1_EchoClient
typealias ValidatedRequest = Trevrpc_Interop_V1_ValidatedRequest

struct ScenarioError: Error, CustomStringConvertible {
    var description: String
}

struct Clients: Sendable {
    let channel: Channel
    /// Opens another channel with the same settings and these options.
    let newChannel: @Sendable (ChannelOptions) throws -> Channel
    let echo: EchoClient
    let validated: Trevrpc_Interop_V1_ValidatedEchoClient
}

/// A thread-safe box for what a call's callbacks report.
final class Recorded<Value: Sendable>: Sendable {
    private let values = Mutex<[Value]>([])

    var all: [Value] { values.withLock { $0 } }

    func append(_ value: Value) {
        values.withLock { $0.append(value) }
    }
}

func expect<T: Equatable>(_ expected: T, _ actual: T, _ what: String) throws {
    guard expected == actual else {
        throw ScenarioError(description: "\(what): expected \(expected), got \(actual)")
    }
}

func expectResponse(_ response: EchoResponse?, _ message: String, _ index: UInt32) throws {
    guard let response else {
        throw ScenarioError(description: "responses ended before (\(message.prefix(32)), \(index))")
    }
    try expect(message, response.message, "message")
    try expect(index, response.index, "index")
}

func expectStatus<T>(_ code: Code, _ message: String, _ call: () async throws -> T) async throws -> RPCError {
    let result: T
    do {
        result = try await call()
    } catch let error as RPCError {
        try expect("\(code) \"\(message)\"", "\(error.code) \"\(error.message)\"", "status")
        return error
    }
    throw ScenarioError(description: "expected \(code) \"\(message)\", got \(result)")
}

func request(_ message: String = "", count: UInt32 = 0, failCode: UInt32 = 0, failMessage: String = "") -> EchoRequest {
    var request = EchoRequest()
    request.message = message
    request.count = count
    request.failCode = failCode
    request.failMessage = failMessage
    return request
}

// MARK: Scenarios

func unary(_ c: Clients) async throws {
    try expectResponse(try await c.echo.unary(request("hello")), "hello", 0)
}

func unaryMetadata(_ c: Clients) async throws {
    let response = try await c.echo.unary(
        request("hello"), options: CallOptions(metadata: Metadata(strings: ["interop-suffix": "!"])))
    try expectResponse(response, "hello!", 0)
}

func unaryError(_ c: Clients) async throws {
    _ = try await expectStatus(.notFound, "missing") {
        try await c.echo.unary(request(failCode: 5, failMessage: "missing"))
    }
}

func unaryRetryDelay(_ c: Clients) async throws {
    let exhausted = try await expectStatus(.resourceExhausted, "slow down") {
        try await c.echo.unary(request(failCode: 8, failMessage: "slow down"))
    }
    try expect(Duration.milliseconds(1500) as Duration?, exhausted.retryDelay, "retry delay")
    let missing = try await expectStatus(.notFound, "missing") {
        try await c.echo.unary(request(failCode: 5, failMessage: "missing"))
    }
    try expect(nil as Duration?, missing.retryDelay, "retry delay")
}

func unaryLarge(_ c: Clients) async throws {
    let large = String(repeating: "x", count: 1_048_576)
    try expectResponse(try await c.echo.unary(request(large)), large, 0)
}

func clientStream(_ c: Clients) async throws {
    let call = c.echo.clientStream()
    for message in ["a", "b", "c"] {
        try await call.send(request(message))
    }
    try expectResponse(try await call.closeAndReceive(), "abc", 3)
}

func serverStream(_ c: Clients) async throws {
    var responses: [String] = []
    for try await response in c.echo.serverStream(request("s", count: 3)) {
        responses.append("\(response.message),\(response.index)")
    }
    try expect(["s,0", "s,1", "s,2"], responses, "responses")
}

func serverStreamError(_ c: Clients) async throws {
    var responses: [String] = []
    _ = try await expectStatus(.failedPrecondition, "stop") {
        for try await response in c.echo.serverStream(request("s", count: 2, failCode: 9, failMessage: "stop")) {
            responses.append("\(response.message),\(response.index)")
        }
    }
    try expect(["s,0", "s,1"], responses, "responses")
}

func bidi(_ c: Clients) async throws {
    let call = c.echo.bidi()
    for (index, message) in ["1", "2", "3"].enumerated() {
        try await call.send(request(message))
        try expectResponse(try await call.receive(), message, UInt32(index))
    }
    await call.closeSend()
    let end = try await call.receive()
    try expect(nil as EchoResponse?, end, "end of the responses")
}

func bidiError(_ c: Clients) async throws {
    let call = c.echo.bidi()
    try await call.send(request("1"))
    try expectResponse(try await call.receive(), "1", 0)
    do {
        try await call.send(request(failCode: 10, failMessage: "abort"))
    } catch {
        // The server can end the call before the second send.
        try expect("\(Code.aborted) \"abort\"", "\(error.code) \"\(error.message)\"", "send status")
    }
    _ = try await expectStatus(.aborted, "abort") { try await call.receive() }
}

func unaryHeaders(_ c: Clients) async throws {
    let headers = Recorded<Metadata>()
    let trailers = Recorded<Metadata>()
    let response = try await c.echo.unary(
        request("hello"),
        options: CallOptions(
            metadata: Metadata(strings: ["interop-header": "h"]),
            onResponseHeaders: { headers.append($0) },
            onResponseMetadata: { trailers.append($0) }))
    try expectResponse(response, "hello", 0)
    try expect([Metadata(strings: ["interop-header": "h"])], headers.all, "headers")
    try expect([Metadata(strings: ["interop-trailer": "h"])], trailers.all, "trailers")
}

func serverStreamHeaders(_ c: Clients) async throws {
    let trailers = Recorded<Metadata>()
    let call = c.echo.serverStream(
        request("s", count: 2),
        options: CallOptions(
            metadata: Metadata(strings: ["interop-header": "h"]), onResponseMetadata: { trailers.append($0) }))
    try expect(Metadata(strings: ["interop-header": "h"]), try await call.headers(), "headers")
    var responses: [String] = []
    for try await response in call {
        responses.append("\(response.message),\(response.index)")
    }
    try expect(["s,0", "s,1"], responses, "responses")
    try expect([Metadata(strings: ["interop-trailer": "h"])], trailers.all, "trailers")
}

func connectionMetadata(_ c: Clients) async throws {
    let channel = try c.newChannel(ChannelOptions(connectionMetadata: Metadata(strings: ["interop-suffix": "!"])))
    defer { channel.close() }
    let echo = EchoClient(channel)
    func call(_ message: String, _ want: String, _ options: CallOptions = CallOptions()) async throws {
        try expectResponse(try await echo.unary(request(message), options: options), want, 0)
    }
    for message in ["a", "b", "c"] {
        try await call(message, message + "!")
    }
    try await call("d", "d?", CallOptions(metadata: Metadata(strings: ["interop-suffix": "?"])))
    try channel.setConnectionMetadata(Metadata(strings: ["interop-suffix": "#"]))
    try await call("e", "e#")
}

func validation(_ c: Clients) async throws {
    try await validationCalls(c.validated, checked: false)
    // The same calls on a channel that checks requests with protovalidate-swift: each broken request
    // fails with the same violation, from the client's own check, and never reaches the server.
    let counter = RejectionCounter(ProtoValidateValidator())
    let channel = try c.newChannel(ChannelOptions(validator: counter))
    defer { channel.close() }
    try await validationCalls(Trevrpc_Interop_V1_ValidatedEchoClient(channel), checked: true)
    let rejected = counter.rejected
    guard rejected == 3 else {
        throw ScenarioError(description: "expected the client to reject 3 requests, it rejected \(rejected)")
    }
}

/// The validation scenario's calls on `client`. On a channel that `checked` requests, the streamed
/// empty message fails its send and the call goes on, so the server answers with the first message
/// only.
func validationCalls(_ client: Trevrpc_Interop_V1_ValidatedEchoClient, checked: Bool) async throws {
    let what = checked ? "checked " : ""
    var hello = ValidatedRequest()
    hello.message = "hello"
    try expectResponse(try await client.unary(hello), "hello", 0)
    var empty = ValidatedRequest()
    empty.message = ""
    var forbidden = ValidatedRequest()
    forbidden.message = "forbidden"
    try await expectViolation("\(what)empty message", "string.min_len", "message") { try await client.unary(empty) }
    try await expectViolation("\(what)forbidden message", "message.not_forbidden", "") {
        try await client.unary(forbidden)
    }
    var first = ValidatedRequest()
    first.message = "a"
    let call = client.clientStream()
    if checked {
        try await call.send(first)
        try await expectViolation("\(what)streamed empty message", "string.min_len", "message") {
            try await call.send(empty)
        }
        try expectResponse(try await call.closeAndReceive(), "a", 1)
        return
    }
    try await expectViolation("streamed empty message", "string.min_len", "message") {
        // The server may fail the call before the second message is sent; the response reports it
        // either way.
        do {
            try await call.send(first)
            try await call.send(empty)
        } catch {}
        return try await call.closeAndReceive()
    }
}

/// `validator`, counting the requests it rejects in `rejected`.
final class RejectionCounter: RequestValidator {
    private let validator: any RequestValidator
    private let count = Mutex(0)

    init(_ validator: any RequestValidator) {
        self.validator = validator
    }

    var rejected: Int { count.withLock { $0 } }

    func validateFunc(for request: RequestType) throws(RPCError) -> ValidateFunc? {
        guard let validate = try validator.validateFunc(for: request) else { return nil }
        return { [self] message, encoded throws(RPCError) in
            do throws(RPCError) {
                try validate(message, encoded)
            } catch {
                count.withLock { $0 += 1 }
                throw error
            }
        }
    }
}

/// Checks that `call` fails with `INVALID_ARGUMENT` and a `buf.validate.Violations` detail holding
/// one violation of `rule`, on the field path `field`, or on the message itself when `field` is
/// empty.
func expectViolation<T>(_ what: String, _ rule: String, _ field: String, _ call: () async throws -> T) async throws {
    let result: T
    do {
        result = try await call()
    } catch let error as RPCError {
        guard error.code == .invalidArgument else {
            throw ScenarioError(
                description: "\(what): got status \(error.code) \"\(error.message)\", want INVALID_ARGUMENT")
        }
        let details = try error.details(Buf_Validate_Violations.self)
        guard !details.isEmpty else {
            throw ScenarioError(description: "\(what): no buf.validate.Violations detail in \(error.details)")
        }
        let violations = details.flatMap(\.violations)
        guard violations.count == 1 else {
            throw ScenarioError(description: "\(what): got \(violations.count) violations, want 1")
        }
        let violation = violations[0]
        let path = violation.field.elements.map(\.fieldName).joined(separator: ".")
        try expect("\(rule) \(field)", "\(violation.ruleID) \(path)", "\(what): rule and field")
        return
    }
    throw ScenarioError(description: "\(what): got \(result), want INVALID_ARGUMENT")
}

func transport(_ c: Clients) async throws {
    let trailers = Recorded<Metadata>()
    let response = try await c.echo.unary(
        request("t"),
        options: CallOptions(
            metadata: Metadata(strings: ["interop-transport": "1"]), onResponseMetadata: { trailers.append($0) }))
    try expectResponse(response, "t", 0)
    let transport = c.channel.transport?.rawValue ?? "none"
    try expect([Metadata(strings: ["interop-transport": transport])], trailers.all, "trailers")
}

func priority(_ c: Clients) async throws {
    let calls: [(Priority?, String)] = [
        (Priority(urgency: 6, incremental: true), "u=6, i"),
        (Priority(urgency: 1), "u=1"),
        (nil, "none"),
    ]
    for (callPriority, want) in calls {
        let trailers = Recorded<Metadata>()
        let response = try await c.echo.unary(
            request("p"),
            options: CallOptions(
                metadata: Metadata(strings: ["interop-priority": "1"]),
                priority: callPriority,
                onResponseMetadata: { trailers.append($0) }))
        try expectResponse(response, "p", 0)
        try expect([Metadata(strings: ["interop-priority": want])], trailers.all, "trailers")
    }
}

/// The server reads back each call's latest priority, which a priority update changes: a
/// server-streaming call's with the request FIN held back, and a bidirectional call's in order with
/// its requests.
func priorityUpdate(_ c: Clients) async throws {
    let initial = Priority(urgency: 6, incremental: true)
    let updated = Priority(urgency: 1)
    let metadata = Metadata(strings: ["interop-priority-update": "u=1"])

    let stream = c.echo.serverStream(
        EchoRequest(), options: CallOptions(metadata: metadata, priority: initial, priorityUpdates: true))
    try expectResponse(try await stream.receive(), "u=6, i", 0)
    stream.setPriority(updated)
    try expectResponse(try await stream.receive(), "u=1", 1)
    try expect(nil, try await stream.receive(), "server stream: end of the responses")

    let call = c.echo.bidi(options: CallOptions(metadata: metadata, priority: initial))
    try await call.send(request("a"))
    try expectResponse(try await call.receive(), "u=6, i", 0)
    call.setPriority(updated)
    try await call.send(request("b"))
    try expectResponse(try await call.receive(), "u=1", 1)
    await call.closeSend()
    try expect(nil, try await call.receive(), "bidi: end of the responses")
}

/// The count a server reports in trailing metadata `key`, as a decimal string.
func metadataCount(_ metadata: Metadata, _ key: String) throws -> Int {
    guard let value = metadata[key], case let text = String(decoding: value, as: UTF8.self), let count = Int(text),
        text.allSatisfy(\.isASCII)
    else {
        throw ScenarioError(
            description: "trailing metadata \(key) = \(String(describing: metadata[key])), want a count")
    }
    return count
}

enum Scenario {
    case run(@Sendable (Clients) async throws -> Void)
    case skip(String)
}

/// Every scenario of interop/README.md, in order; those this client cannot run yet name why.
let scenarios: [(String, Scenario)] = [
    ("unary", .run(unary)),
    ("unary-metadata", .run(unaryMetadata)),
    ("unary-error", .run(unaryError)),
    ("unary-retry-delay", .run(unaryRetryDelay)),
    ("unary-large", .run(unaryLarge)),
    ("client-stream", .run(clientStream)),
    ("server-stream", .run(serverStream)),
    ("server-stream-error", .run(serverStreamError)),
    ("bidi", .run(bidi)),
    ("bidi-error", .run(bidiError)),
    ("unary-headers", .run(unaryHeaders)),
    ("server-stream-headers", .run(serverStreamHeaders)),
    ("unreliable", .run(unreliable)),
    ("droppable", .run(droppable)),
    ("droppable-tagged", .run(droppableTagged)),
    ("compressed", .run(compressed)),
    ("compressed-stream", .run(compressedStream)),
    ("refused-stream", .run(refusedStream)),
    ("compressed-plain", .run(compressedPlain)),
    ("connection-metadata", .run(connectionMetadata)),
    ("validation", .run(validation)),
    ("transport", .run(transport)),
    ("priority", .run(priority)),
    ("priority-update", .run(priorityUpdate)),
    ("editions", .run(editions)),
    ("early-data", .run(earlyData)),
]

let deadline = Duration.seconds(10)

func say(_ line: String) {
    FileHandle.standardOutput.write(Data((line + "\n").utf8))
}

func fail(_ line: String, code: Int32) -> Never {
    FileHandle.standardError.write(Data((line + "\n").utf8))
    exit(code)
}

/// Runs `scenario` until `deadline`; a scenario still running then is cancelled.
func runScenario(_ scenario: @escaping @Sendable (Clients) async throws -> Void, _ clients: Clients) async throws {
    try await withThrowingTaskGroup(of: Bool.self) { group in
        group.addTask {
            try await scenario(clients)
            return true
        }
        group.addTask {
            try await Task.sleep(for: deadline)
            return false
        }
        defer { group.cancelAll() }
        guard try await group.next() == true else {
            throw ScenarioError(description: "no result within \(deadline)")
        }
    }
}

struct Arguments {
    var addr = ""
    var ca = ""
    var serverName = "localhost"
    var transport = "quic"
    var tcpAddr: String?
    var expectTransport: String?
    var scenarios: Set<String>?
    var dictionary: String?
    /// The relay's address for the scenario that sends early data. This client never does: it only accepts the flag.
    var earlyAddr: String?
}

func parseArguments() -> Arguments {
    var args = CommandLine.arguments.dropFirst()
    let usage =
        "usage: trevrpc-interop-swift client --addr <host:port> --ca <cert.pem> [--server-name <name>] [--transport quic|tcp|auto] [--tcp-addr <host:port>] [--expect-transport quic|qmux] [--dictionary <file>] [--scenarios <name,...>] [--early-addr <host:port>]"
    guard args.first == "client" else { fail(usage, code: 2) }
    args = args.dropFirst()
    if args.first == "--help" || args.first == "-h" {
        say(usage)
        exit(0)
    }
    var parsed = Arguments()
    while let flag = args.first {
        args = args.dropFirst()
        guard let value = args.first else { fail("client: \(flag) needs a value\n\(usage)", code: 2) }
        args = args.dropFirst()
        switch flag {
        case "--addr": parsed.addr = value
        case "--ca": parsed.ca = value
        case "--server-name": parsed.serverName = value
        case "--transport":
            guard ["quic", "tcp", "auto"].contains(value) else { fail("client: unknown transport \(value)", code: 2) }
            parsed.transport = value
        case "--expect-transport":
            guard ["quic", "qmux"].contains(value) else { fail("client: unknown transport \(value)", code: 2) }
            parsed.expectTransport = value
        case "--scenarios": parsed.scenarios = Set(value.split(separator: ",").map(String.init))
        case "--tcp-addr": parsed.tcpAddr = value
        case "--dictionary": parsed.dictionary = value
        case "--early-addr": parsed.earlyAddr = value
        default: fail("client: unknown flag \(flag)\n\(usage)", code: 2)
        }
    }
    guard !parsed.addr.isEmpty, !parsed.ca.isEmpty else { fail(usage, code: 2) }
    return parsed
}

@main
struct Interop {
    static func main() async {
        // swift-nio-quic logs every handshake step at info; the cell's log needs its problems.
        LoggingSystem.bootstrap { label in
            var handler = StreamLogHandler.standardError(label: label)
            handler.logLevel = .warning
            return handler
        }
        // The load-benchmark client of bench/README.md, in Bench.swift.
        if CommandLine.arguments.dropFirst().first == "bench" {
            exit(await Bench.main(Array(CommandLine.arguments.dropFirst(2))))
        }
        let args = parseArguments()
        if let selected = args.scenarios {
            let unknown = selected.subtracting(scenarios.map(\.0))
            if !unknown.isEmpty {
                fail("client: unknown scenarios: \(unknown.sorted().joined(separator: ", "))", code: 2)
            }
        }
        let quic = QUICDialer(serverName: args.serverName, trustRootsPath: args.ca)
        let qmux = QMuxDialer(address: args.tcpAddr ?? args.addr, serverName: args.serverName, trustRootsPath: args.ca)
        let dialer: any Dialer =
            switch args.transport {
            case "tcp": qmux
            case "auto": FallbackDialer(primary: quic, fallback: qmux)
            default: quic
            }
        // Every channel holds compression settings, so it compresses without a dictionary and
        // stream-compresses, and with --dictionary, compresses Echo messages with it.
        let compression: Compression
        do {
            var dictionaries: [CompressionDictionary] = []
            if let path = args.dictionary {
                let data = try Data(contentsOf: URL(fileURLWithPath: path))
                dictionaries.append(CompressionDictionary(Array(data), messages: interopMessageTypes))
            }
            compression = try Compression(dictionaries: dictionaries)
        } catch {
            fail("client: invalid --dictionary: \(error)", code: 2)
        }
        let newChannel: @Sendable (ChannelOptions) throws -> Channel = { options in
            var options = options
            options.compression = options.compression ?? compression
            return try Channel(address: args.addr, dialer: dialer, options: options)
        }
        let channel: Channel
        do {
            channel = try newChannel(ChannelOptions())
            try await channel.connect()
        } catch {
            fail("client: could not connect: \(error)", code: 1)
        }
        if let expected = args.expectTransport, expected != channel.transport?.rawValue {
            fail("client: connected over \(channel.transport?.rawValue ?? "nothing"), expected \(expected)", code: 1)
        }
        let clients = Clients(
            channel: channel,
            newChannel: newChannel,
            echo: EchoClient(channel),
            validated: Trevrpc_Interop_V1_ValidatedEchoClient(channel))
        var passed = true
        for (name, scenario) in scenarios {
            if let selected = args.scenarios, !selected.contains(name) {
                say("skip \(name): the server does not support it")
                continue
            }
            switch scenario {
            case .skip(let reason):
                say("skip \(name): \(reason)")
            case .run(let body):
                do {
                    try await runScenario(body, clients)
                    say("ok \(name)")
                } catch {
                    passed = false
                    say("fail \(name): \(error)")
                }
            }
        }
        channel.close()
        exit(passed ? 0 : 1)
    }
}
