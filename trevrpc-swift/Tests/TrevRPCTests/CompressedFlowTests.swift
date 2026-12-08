// Compression on calls with a flow: the compressed messages of datagrams and message streams, and
// why such a call never compresses its requests optimistically.

import Testing

@testable import TrevRPC

/// Responses that may travel as datagrams, and may be compressed without a dictionary.
private let compressedWatchMethod = MethodDescriptor<Text, Text>(
    path: "/test.Echo/CompressedWatch", kind: .serverStreaming, responseDelivery: .unreliable,
    compression: .message)
/// Stream-compressed requests, and responses that may travel as datagrams.
private let streamedFeedMethod = MethodDescriptor<Text, Text>(
    path: "/test.Echo/Feed", kind: .bidiStreaming, responseDelivery: .unreliable, compression: .stream)

@Suite(.timeLimit(.minutes(1)))
struct CompressedFlowTests {
    @Test func aCompressedDatagramMessageIsDecompressedWithTheCallsDictionaries() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.serverStream(compressedWatchMethod, text("go"))
        let stream = await connection.accept()
        #expect(await stream.receiveFrame()?.type == FrameType.request.rawValue)
        stream.send(FrameType.answer.rawValue, answer(dictionaries: [DictionaryInfo(id: 0)]))
        stream.send(FrameType.headers.rawValue)
        let compressed = try #require(compressMessage(encoded(largeRecord), .plain, level: 1))
        flows.sendToClient(encodeDatagram(flow: 1, frame: encodeFrame(.zstdMessage, compressed)))
        #expect(try await call.receive() == text(largeRecord))
        // A stream-compressed message never travels outside the call's stream: it is dropped.
        let encoder = StreamCompressor(dictionary: nil, level: 1)
        flows.sendToClient(
            encodeDatagram(flow: 1, frame: encodeFrame(.zstdStreamMessage, encoder.compress(encoded("stream")))))
        flows.sendToClient(encodeDatagram(flow: 1, frame: messageFrame("after")))
        #expect(try await call.receive() == text("after"))
        stream.send(FrameType.status.rawValue, status(), end: true)
        #expect(try await call.receive() == nil)
    }

    @Test func aCallWithAFlowIsNeverOptimistic() async throws {
        // Without a flow, the call compresses its requests optimistically.
        let (plainChannel, plainConnection) = try makeChannel()
        let plainCall = plainChannel.bidiStream(streamedFeedMethod)
        try await plainCall.send(text("a"))
        let plainStream = await plainConnection.accept()
        #expect(try await receiveRequest(plainStream).mode == StreamCompressionMode.optimistic.rawValue)
        plainCall.cancel()
        // With one, it waits for the server's answer: a replay would need a flow of its own.
        let (channel, connection, _) = try makeFlowChannel()
        let call = channel.bidiStream(streamedFeedMethod)
        try await call.send(text("a"))
        let stream = await connection.accept()
        let frame = try #require(await stream.receiveFrame())
        #expect(frame.type == FrameType.request.rawValue)
        var flow: UInt64 = 0
        var reader = ProtoReader(frame.payload)
        while let field = try reader.next() {
            if field.number == 5 { flow = try field.value.integer() }
        }
        #expect(flow == 1)
        #expect(try SentRequest(frame.payload).mode == StreamCompressionMode.enabled.rawValue)
        call.cancel()
    }
}
