// The compression scenarios of interop/README.md: compressed, compressed-stream, refused-stream and
// compressed-plain.

import TrevRPC

typealias CompressedEchoClient = Trevrpc_Interop_V1_CompressedEchoClient
typealias RefusingEchoClient = Trevrpc_Interop_V1_RefusingEchoClient
typealias PlainMessage = Trevrpc_Interop_V1_PlainMessage

/// The message types the interop dictionary compresses.
let interopMessageTypes = [EchoRequest.protoMessageName, EchoResponse.protoMessageName]

let streamCompressedReceived = "interop-stream-compressed-received"
let fieldCompressedReceived = "interop-field-compressed-received"
let plainCompressedReceived = "interop-plain-compressed-received"

/// The message of the plain.records compression golden vector: a JSON record that compresses
/// without a dictionary.
let plainRecord =
    #"{"service":"search","region":"us-east-1","status":200,"latency_ms":118,"path":"/v1/search","#
    + #""query":"wireless headphones","results":[{"id":"p-1001","title":"Wireless headphones","#
    + #""price":59.99},{"id":"p-1002","title":"Wireless earbuds","price":39.99},{"id":"p-1003","#
    + #""title":"Wireless headphones pro","price":129.99}]}"#

let compressedMessages = 3
let compressedStreamMessages = 8
/// The compressed-stream messages a server receives stream-compressed from an optimistic client:
/// the third and every later one.
let optimisticStreamCompressed = compressedStreamMessages - 2
/// The compressed-stream bidi messages a server that implements field compression receives
/// field-compressed: every one after the first, which goes before the server's answer.
let fieldCompressedMessages = compressedStreamMessages - 1

/// Like the documents the interop dictionary was trained on, so it compresses.
func compressedMessage(_ i: Int) -> String {
    #"{"service":"search","region":"us-east-1","status":404,"latency_ms":\#(100 + i)}"#
}

func expectAtLeast(_ minimum: Int, _ received: Int) throws {
    guard received >= minimum else {
        throw ScenarioError(
            description:
                "\(streamCompressedReceived) = \(received): expected at least \(minimum) requests to arrive stream-compressed"
        )
    }
}

/// Runs `body`, prefixing a scenario failure with `what`.
func step(_ what: String, _ body: () async throws -> Void) async throws {
    do {
        try await body()
    } catch let error as ScenarioError {
        throw ScenarioError(description: "\(what): \(error.description)")
    } catch {
        throw ScenarioError(description: "\(what): \(error)")
    }
}

func compressed(_ c: Clients) async throws {
    for i in 0..<2 {
        let response = try await c.echo.unary(request(compressedMessage(i)))
        try expect(compressedMessage(i), response.message, "unary \(i)")
    }
    let call = c.echo.bidi()
    for i in 0..<compressedMessages {
        try await call.send(request(compressedMessage(i)))
    }
    await call.closeSend()
    for i in 0..<compressedMessages {
        try expectResponse(try await call.receive(), compressedMessage(i), UInt32(i))
    }
    let end = try await call.receive()
    try expect(nil as EchoResponse?, end, "end of the responses")
}

/// Checks that a server that reports field-compressed requests, as one that implements field
/// compression does, received at least `minFields` of them: more than zstd alone, which starts from
/// the third message, could have compressed. Servers without the report are not checked.
func expectFieldCompressed(_ trailers: Metadata, atLeast minFields: Int) throws {
    guard trailers[fieldCompressedReceived] != nil else { return }
    let received = try metadataCount(trailers, fieldCompressedReceived)
    guard received >= minFields else {
        throw ScenarioError(
            description:
                "\(fieldCompressedReceived) = \(received): expected at least \(minFields) requests to arrive field-compressed"
        )
    }
}

/// The compressed-stream messages echoed one at a time, with response headers read before the first
/// echo; the server must have received at least `minCompressed` stream-compressed and, if it reports
/// field-compressed ones, at least `minFields` of those.
func compressedBidi(_ c: Clients, minCompressed: Int, minFields: Int) async throws {
    let call = CompressedEchoClient(c.channel).bidi(
        options: CallOptions(metadata: Metadata(strings: ["interop-header": "h"])))
    for i in 0..<compressedStreamMessages {
        try await call.send(request(compressedMessage(i)))
        if i == 0 {
            try expect(Metadata(strings: ["interop-header": "h"]), try await call.headers(), "headers")
        }
        try expectResponse(try await call.receive(), compressedMessage(i), UInt32(i))
    }
    await call.closeSend()
    let end = try await call.receive()
    try expect(nil as EchoResponse?, end, "end of the responses")
    let status = try await call.status()
    try expect(Array("h".utf8), status.metadata["interop-trailer"] ?? [], "trailing metadata interop-trailer")
    try expectAtLeast(minCompressed, try metadataCount(status.metadata, streamCompressedReceived))
    try expectFieldCompressed(status.metadata, atLeast: minFields)
}

/// The compressed-stream messages sent at once, their concatenation echoed, each received once; with
/// `minCompressed` above zero, at least that many arrived stream-compressed.
func compressedClientStream(
    _ start: (CallOptions) -> ClientStreamingCall<EchoRequest, EchoResponse>, minCompressed: Int
) async throws {
    let trailers = Recorded<Metadata>()
    let call = start(CallOptions(onResponseMetadata: { trailers.append($0) }))
    for i in 0..<compressedStreamMessages {
        try await step("send \(i)") { try await call.send(request(compressedMessage(i))) }
    }
    var received: EchoResponse?
    try await step("close and receive") { received = try await call.closeAndReceive() }
    let response = received!
    let want = (0..<compressedStreamMessages).map(compressedMessage).joined()
    try expectResponse(response, want, UInt32(compressedStreamMessages))
    if minCompressed > 0 {
        try expectAtLeast(minCompressed, try metadataCount(trailers.all.first ?? [:], streamCompressedReceived))
    }
}

func compressedStream(_ c: Clients) async throws {
    let compressed = CompressedEchoClient(c.channel)
    try await step("bidi") {
        try await compressedBidi(c, minCompressed: optimisticStreamCompressed, minFields: fieldCompressedMessages)
    }
    try await step("client stream") {
        try await compressedClientStream(
            { compressed.clientStream(options: $0) }, minCompressed: optimisticStreamCompressed)
    }
}

func refusedStream(_ c: Clients) async throws {
    let refusing = RefusingEchoClient(c.channel)
    let compressed = CompressedEchoClient(c.channel)
    try await step("refused client stream") {
        try await compressedClientStream({ refusing.clientStream(options: $0) }, minCompressed: 0)
    }
    try await step("bidi") { try await compressedBidi(c, minCompressed: 1, minFields: 0) }
    try await step("client stream") {
        try await compressedClientStream(
            { compressed.clientStream(options: $0) }, minCompressed: optimisticStreamCompressed)
    }
}

func compressedPlain(_ c: Clients) async throws {
    let text = plainRecord + plainRecord
    let compressed = CompressedEchoClient(c.channel)
    for call in 0..<2 {
        let trailers = Recorded<Metadata>()
        var message = PlainMessage()
        message.text = text
        let response = try await compressed.plain(
            message, options: CallOptions(onResponseMetadata: { trailers.append($0) }))
        try expect(text, response.text, "call \(call) echo")
        let received = trailers.all.first?[plainCompressedReceived] ?? []
        try expect(
            true, received == Array("0".utf8) || received == Array("1".utf8), "call \(call) \(plainCompressedReceived)")
        if call == 1 {
            try expect(Array("1".utf8), received, "call \(call) \(plainCompressedReceived)")
        }
    }
}
