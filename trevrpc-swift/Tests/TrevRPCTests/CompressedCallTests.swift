// Compressed calls against a scripted server: what the REQUEST negotiates, the frames request
// messages travel in, the decoding of compressed responses, and optimistic stream compression with
// its replay.

import SwiftProtobuf
import Testing

@testable import TrevRPC

let plainUnaryMethod = MethodDescriptor<Text, Text>(path: "/test.Compressed/Plain", kind: .unary, compression: .message)
let redactedUnaryMethod = MethodDescriptor<Text, Text>(
    path: "/test.Compressed/Redacted", kind: .unary, compression: .stream, requestRedacted: true,
    responseRedacted: true)
let streamClientMethod = MethodDescriptor<Text, Text>(
    path: "/test.Compressed/ClientStream", kind: .clientStreaming, compression: .stream)
let streamServerMethod = MethodDescriptor<Text, Text>(
    path: "/test.Compressed/ServerStream", kind: .serverStreaming, compression: .stream)
let streamBidiMethod = MethodDescriptor<Text, Text>(
    path: "/test.Compressed/Bidi", kind: .bidiStreaming, compression: .stream)

/// The golden d1 dictionary, for `google.protobuf.StringValue`.
func goldenCompression() throws -> Compression {
    try Compression(dictionaries: [
        CompressionDictionary(zstdGolden["dict.d1.dictionary"]!, messages: [Text.protoMessageName])
    ])
}

/// A record that compresses with d1.
let record = String(decoding: zstdGolden["ok.small.message"]!, as: UTF8.self)
/// A record of 630 bytes, which compresses without a dictionary.
let largeRecord = String(
    decoding: zstdGolden["plain.records.message"]! + zstdGolden["plain.records.message"]!, as: UTF8.self)

/// The negotiation fields of a REQUEST the client wrote.
struct SentRequest: Equatable {
    var accept: [UInt32] = []
    var query: [DictionaryInfo] = []
    var mode: UInt64 = 0
    var fields = false
    var timeoutNanos: UInt64 = 0

    init(accept: [UInt32] = [], query: [DictionaryInfo] = [], mode: UInt64 = 0) {
        self.accept = accept
        self.query = query
        self.mode = mode
    }

    init(_ payload: [UInt8]) throws {
        var reader = ProtoReader(payload)
        while let field = try reader.next() {
            switch field.number {
            case 4: timeoutNanos = try field.value.integer()
            case 6:
                let packed = try field.value.bytes()
                var i = 0
                while i < packed.count {
                    var value: UInt64 = 0
                    var shift: UInt64 = 0
                    while true {
                        let byte = packed[i]
                        i += 1
                        value |= UInt64(byte & 0x7f) << shift
                        shift += 7
                        if byte & 0x80 == 0 { break }
                    }
                    accept.append(UInt32(value))
                }
            case 7:
                var info = DictionaryInfo(id: 0)
                var infoReader = ProtoReader(try field.value.bytes())
                while let infoField = try infoReader.next() {
                    switch infoField.number {
                    case 1: info.id = try infoField.value.uint32()
                    case 2: info.fingerprint = try infoField.value.bytes()
                    default: break
                    }
                }
                query.append(info)
            case 8: mode = try field.value.integer()
            case 12: fields = try field.value.bool()
            default: break
            }
        }
    }
}

func answer(
    dictionaries: [DictionaryInfo] = [], streamCompression: Bool = false, fieldCompression: Bool = false
) -> [UInt8] {
    var out = ProtoWriter()
    for info in dictionaries {
        out.lengthField(1, info.encode())
    }
    out.boolField(2, streamCompression)
    out.boolField(5, fieldCompression)
    return out.bytes
}

func refusedStatus() -> [UInt8] {
    var out = ProtoWriter()
    out.varintField(1, 8)
    out.boolField(4, true)
    return out.bytes
}

let d1Info = DictionaryInfo(id: 1, fingerprint: zstdGolden["dict.d1.fingerprint"]!)

/// Reads a REQUEST and returns its negotiation fields.
func receiveRequest(_ stream: FakeStream) async throws -> SentRequest {
    let frame = try #require(await stream.receiveFrame())
    #expect(frame.type == FrameType.request.rawValue)
    return try SentRequest(frame.payload)
}

/// Reads request messages to the end of the request stream: each one's frame type and text,
/// decompressed with `accepted`, and decoded if field-compressed.
func receiveMessages(_ stream: FakeStream, accepted: AcceptedDictionaries = [0: .plain]) async throws -> [(
    UInt64, String
)] {
    let decoder = StreamDecompressor()
    let fields = FieldDecoder()
    var messages: [(UInt64, String)] = []
    while let frame = await stream.receiveFrame() {
        let payload: [UInt8]
        switch frame.type {
        case FrameType.message.rawValue: payload = frame.payload
        case FrameType.zstdMessage.rawValue:
            payload = try decompressMessage(frame.payload, accepted: accepted, maxSize: defaultMaxFrameSize)
        case FrameType.zstdStreamMessage.rawValue:
            payload = try decoder.decompress(frame.payload, accepted: accepted, maxSize: defaultMaxFrameSize)
        case FrameType.fieldMessage.rawValue:
            payload = try fields.decode(frame.payload, maxSize: defaultMaxFrameSize)
        case FrameType.zstdFieldMessage.rawValue:
            let inner = try decoder.decompress(frame.payload, accepted: accepted, maxSize: defaultMaxFrameSize)
            payload = try fields.decode(inner, maxSize: defaultMaxFrameSize)
        default:
            Issue.record("unexpected frame type \(frame.type)")
            continue
        }
        messages.append((frame.type, try Text(serializedBytes: payload).value))
    }
    return messages
}

@Suite struct DictionaryNegotiationTests {
    @Test func aCallQueriesUntilAnsweredAndLaterRequestsUseTheSharedDictionary() async throws {
        let (channel, connection) = try makeChannel(ChannelOptions(compression: try goldenCompression()))
        let first = Task { try await channel.unary(unaryMethod, text(record)) }
        let stream1 = await connection.accept()
        #expect(try await receiveRequest(stream1) == SentRequest(accept: [1], query: [DictionaryInfo(id: 0), d1Info]))
        let sent1 = try await receiveMessages(stream1, accepted: acceptD1())
        #expect(sent1.map(\.0) == [FrameType.message.rawValue])
        stream1.send(FrameType.answer.rawValue, answer(dictionaries: [d1Info]))
        let compressed = try #require(compressMessage(encoded(record + "!"), .dictionary(goldenDictionary), level: 1))
        stream1.send(FrameType.zstdMessage.rawValue, compressed)
        stream1.send(3, status(), end: true)
        #expect(try await first.value == text(record + "!"))

        let second = Task { try await channel.unary(unaryMethod, text(record)) }
        let stream2 = await connection.accept()
        #expect(try await receiveRequest(stream2) == SentRequest(accept: [1]))
        let sent2 = try await receiveMessages(stream2, accepted: acceptD1())
        #expect(sent2.map(\.0) == [FrameType.zstdMessage.rawValue] && sent2.map(\.1) == [record])
        stream2.send(0, encoded("ok"))
        stream2.send(3, status(), end: true)
        #expect(try await second.value == text("ok"))
    }

    @Test func aDictionaryTheAnswerLeftOutIsNeitherUsedNorAccepted() async throws {
        let (channel, connection) = try makeChannel(ChannelOptions(compression: try goldenCompression()))
        let first = Task { try await channel.unary(unaryMethod, text(record)) }
        let stream1 = await connection.accept()
        _ = try await receiveRequest(stream1)
        stream1.send(FrameType.answer.rawValue, answer())
        // The answer took d1 out of what the call accepts.
        let compressed = try #require(compressMessage(encoded(record), .dictionary(goldenDictionary), level: 1))
        stream1.send(FrameType.zstdMessage.rawValue, compressed)
        stream1.send(3, status(), end: true)
        let error = try await #require(throws: RPCError.self) { try await first.value }
        #expect(error.code == .internal)

        let second = Task { try await channel.unary(unaryMethod, text(record)) }
        let stream2 = await connection.accept()
        #expect(try await receiveRequest(stream2) == SentRequest())
        let sent2 = try await receiveMessages(stream2)
        #expect(sent2.map(\.0) == [FrameType.message.rawValue])
        stream2.send(3, status(5), end: true)
        _ = try? await second.value
    }

    @Test func aResponseOverTheFrameLimitIsResourceExhausted() async throws {
        let (channel, connection) = try makeChannel(ChannelOptions(compression: try goldenCompression()))
        // The compressed frame fits the limit; the message it declares does not.
        let call = Task { try await channel.unary(unaryMethod, text("x"), options: CallOptions(maxFrameSize: 64)) }
        let stream = await connection.accept()
        _ = try await receiveRequest(stream)
        stream.send(FrameType.zstdMessage.rawValue, zstdGolden["ok.small.payload"]!)
        let error = try await #require(throws: RPCError.self) { try await call.value }
        #expect(error.code == .resourceExhausted)
    }
}

@Suite struct PlainCompressionTests {
    @Test func messagesCompressWithoutADictionaryOnceTheConnectionSharesIt() async throws {
        let (channel, connection) = try makeChannel()
        let first = Task { try await channel.unary(plainUnaryMethod, text(largeRecord)) }
        let stream1 = await connection.accept()
        #expect(try await receiveRequest(stream1) == SentRequest(accept: [0], query: [DictionaryInfo(id: 0)]))
        #expect(try await receiveMessages(stream1).map(\.0) == [FrameType.message.rawValue])
        stream1.send(FrameType.answer.rawValue, answer(dictionaries: [DictionaryInfo(id: 0)]))
        let response = try #require(compressMessage(encoded(largeRecord), .plain, level: 1))
        stream1.send(FrameType.zstdMessage.rawValue, response)
        stream1.send(3, status(), end: true)
        #expect(try await first.value == text(largeRecord))

        // Under 256 bytes, a message goes uncompressed even where it would shrink.
        let short = String(repeating: "a", count: 200)
        for (message, type) in [(largeRecord, FrameType.zstdMessage), (short, .message)] {
            let call = Task { try await channel.unary(plainUnaryMethod, text(message)) }
            let stream = await connection.accept()
            #expect(try await receiveRequest(stream) == SentRequest(accept: [0]))
            let sent = try await receiveMessages(stream)
            #expect(sent.map(\.0) == [type.rawValue], "\(message.count) \(sent.map(\.0))")
            #expect(sent.map(\.1) == [message])
            stream.send(0, encoded("ok"))
            stream.send(3, status(), end: true)
            _ = try await call.value
        }
    }

    @Test func redactedTypesNeitherCompressNorAcceptWithoutADictionary() async throws {
        let (channel, connection) = try makeChannel()
        let call = Task { try await channel.unary(redactedUnaryMethod, text(largeRecord)) }
        let stream = await connection.accept()
        #expect(try await receiveRequest(stream) == SentRequest())
        let compressed = try #require(compressMessage(encoded(largeRecord), .plain, level: 1))
        stream.send(FrameType.zstdMessage.rawValue, compressed)
        let error = try await #require(throws: RPCError.self) { try await call.value }
        #expect(error.code == .internal)
    }

    @Test func aStreamMessageOnACallThatDidNotEnableItIsInternal() async throws {
        let (channel, connection) = try makeChannel()
        let call = Task { try await channel.unary(plainUnaryMethod, text("x")) }
        let stream = await connection.accept()
        stream.send(FrameType.zstdStreamMessage.rawValue, zstdGolden["stream.plain.0.payload"]!)
        let error = try await #require(throws: RPCError.self) { try await call.value }
        #expect(error.code == .internal)
    }
}

@Suite struct StreamCompressionTests {
    @Test func anOptimisticCallStreamCompressesFromItsThirdRequest() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.clientStream(streamClientMethod)
        let server = Task { () throws -> [(UInt64, String)] in
            let stream = await connection.accept()
            #expect(try await receiveRequest(stream).mode == StreamCompressionMode.optimistic.rawValue)
            stream.send(FrameType.answer.rawValue, answer(streamCompression: true))
            let messages = try await receiveMessages(stream)
            stream.send(0, encoded("done"))
            stream.send(3, status(), end: true)
            return messages
        }
        for i in 0..<5 {
            try await call.send(text(record + "\(i)"))
        }
        #expect(try await call.closeAndReceive() == text("done"))
        let messages = try await server.value
        #expect(messages.map(\.1) == (0..<5).map { record + "\($0)" })
        #expect(messages.map(\.0) == [0, 0, 5, 5, 5])
        #expect(channel.streamBudget?.inUse == 0)
    }

    @Test func aRefusedCallIsReplayedOnceWithoutOptimismAndTheNextWaitsForItsAnswer() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.clientStream(streamClientMethod, options: CallOptions(timeout: .seconds(60)))
        let requests = (0..<4).map { record + "\($0)" }
        for request in requests {
            try await call.send(text(request))
        }
        let result = Task { try await call.closeAndReceive() }
        let refused = await connection.accept()
        #expect(try await receiveRequest(refused).mode == StreamCompressionMode.optimistic.rawValue)
        #expect(try await receiveMessages(refused).map(\.0) == [0, 0, 5, 5])
        refused.send(3, refusedStatus(), end: true)
        #expect(await refused.clientStopCode() == 1)

        let replay = await connection.accept()
        let replayed = try await receiveRequest(replay)
        #expect(replayed.mode == StreamCompressionMode.enabled.rawValue)
        #expect(replayed.timeoutNanos > 0 && replayed.timeoutNanos <= 60_000_000_000)
        let messages = try await receiveMessages(replay)
        #expect(messages.map(\.1) == requests && messages.map(\.0) == [0, 0, 0, 0])
        #expect(replay.clientFIN)
        replay.send(0, encoded("done"))
        replay.send(3, status(), end: true)
        #expect(try await result.value == text("done"))
        #expect(channel.streamBudget?.inUse == 0)

        // The connection stopped being optimistic: the next call waits for its answer, which makes
        // the one after it optimistic again.
        let next = channel.clientStream(streamClientMethod)
        let nextStream = Task { await connection.accept() }
        try await next.send(text("a"))
        let stream = await nextStream.value
        #expect(try await receiveRequest(stream).mode == StreamCompressionMode.enabled.rawValue)
        stream.send(FrameType.answer.rawValue, answer(streamCompression: true))
        stream.send(3, status(5), end: true)
        _ = try? await next.closeAndReceive()
        let after = channel.clientStream(streamClientMethod)
        let afterStream = Task { await connection.accept() }
        try await after.send(text("b"))
        #expect(try await receiveRequest(await afterStream.value).mode == StreamCompressionMode.optimistic.rawValue)
        after.cancel()
    }

    @Test func aSendHeldWhenTheServerRefusesAndStopsGoesOutInTheReplay() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.bidiStream(streamBidiMethod)
        let streamTask = Task { await connection.accept() }
        try await call.send(text("a"))
        let refused = await streamTask.value
        _ = try await receiveRequest(refused)
        refused.holdWrites()
        let held = Task { try await call.send(text("b")) }
        while refused.heldWriters == 0 { await Task.yield() }
        refused.send(3, refusedStatus(), end: true)
        refused.stop(0)
        let replay = await connection.accept()
        #expect(try await receiveRequest(replay).mode == StreamCompressionMode.enabled.rawValue)
        try await held.value
        await call.closeSend()
        #expect(try await receiveMessages(replay).map(\.1) == ["a", "b"])
        replay.send(0, encoded("a"))
        replay.send(3, status(), end: true)
        #expect(try await call.receive() == text("a"))
        #expect(try await call.receive() == nil)
    }

    @Test func anOptimisticResponseMustStartWithItsAnswer() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.bidiStream(streamBidiMethod)
        let streamTask = Task { await connection.accept() }
        try await call.send(text("a"))
        // The call holds the context it would decode responses with.
        #expect(channel.streamBudget?.inUse ?? 0 >= decoderCost)
        let stream = await streamTask.value
        stream.send(2, headersPayload([:]))
        stream.send(3, status(), end: true)
        let error = try await #require(throws: RPCError.self) { try await call.receive() }
        #expect(error.code == .internal)
        #expect(channel.streamBudget?.inUse == 0)
    }

    @Test func theBudgetDecidesWhatACallOffers() async throws {
        func mode(_ options: ChannelOptions, _ start: (Channel) -> Void) async throws -> SentRequest {
            let (channel, connection) = try makeChannel(options)
            start(channel)
            let stream = await connection.accept()
            defer { stream.send(3, status(1), end: true) }
            return try await receiveRequest(stream)
        }
        // Off: neither direction.
        let off = try await mode(ChannelOptions(streamCompressionMemory: -1)) { channel in
            _ = Task { try await channel.bidiStream(streamBidiMethod).send(text("a")) }
        }
        #expect(off.mode == 0)
        // No room to decode responses: the call offers nothing.
        let small = ChannelOptions(streamCompressionMemory: 100 * 1024)
        let bidi = try await mode(small) { channel in
            _ = Task { try await channel.bidiStream(streamBidiMethod).send(text("a")) }
        }
        #expect(bidi.mode == 0)
        // No room to compress requests: not optimistic.
        let upload = try await mode(small) { channel in
            _ = Task { try await channel.clientStream(streamClientMethod).send(text("a")) }
        }
        #expect(upload.mode == StreamCompressionMode.enabled.rawValue)
    }

    @Test func streamCompressedResponsesDecodeAsTheyArrive() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(streamServerMethod, text("go"))
        let stream = await connection.accept()
        #expect(try await receiveRequest(stream).mode == StreamCompressionMode.enabled.rawValue)
        let encoder = StreamCompressor(dictionary: nil, level: 1)
        for i in 0..<4 {
            stream.send(FrameType.zstdStreamMessage.rawValue, encoder.compress(encoded(record + "\(i)")))
            #expect(try await call.receive() == text(record + "\(i)"))
        }
        stream.send(3, status(), end: true)
        #expect(try await call.receive() == nil)
        #expect(channel.streamBudget?.inUse == 0)
    }

    @Test func aCorruptStreamMessageEndsTheCall() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(streamServerMethod, text("go"))
        let stream = await connection.accept()
        stream.send(FrameType.zstdStreamMessage.rawValue, zstdGolden["stream_bad.truncated.payload"]!)
        let error = try await #require(throws: RPCError.self) { try await call.receive() }
        #expect(error.code == .internal)
        #expect(await stream.clientStopCode() == 1)
    }
}
