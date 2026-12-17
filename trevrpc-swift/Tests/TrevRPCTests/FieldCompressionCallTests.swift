// Field compression on calls: what a call offers and what its budget holds for it, the frames it
// sends once the server's answer enables them, the decoding of field-compressed responses, and the
// replay of a refused optimistic call.

import SwiftProtobuf
import Testing

@testable import TrevRPC

/// What a method that allows stream compression, of `kind`, tells compression.
private func streamTraits(
    _ kind: MethodKind, requests: Delivery = .reliable, responses: Delivery = .reliable, redactedResponses: Bool = false
) -> CompressionTraits {
    var traits = CompressionTraits(kind: kind)
    traits.compression = .stream
    traits.requestDelivery = requests
    traits.responseDelivery = responses
    traits.responseRedacted = redactedResponses
    return traits
}

private func makeCompression(
    _ traits: CompressionTraits, budget: StreamBudget? = StreamBudget(limit: defaultStreamCompressionMemory),
    fields: Bool = true, flow: Bool = false, maxFrameSize: Int = defaultMaxFrameSize
) -> CallCompression {
    CallCompression(
        config: .standard, connection: ConnectionCompression(), budget: budget, traits: traits, flow: flow,
        fields: fields, maxFrameSize: maxFrameSize)
}

/// The frame `prepared` is, for a call that keeps nothing.
private func frame(_ prepared: PreparedRequest) throws -> Frame {
    guard case .frame(let bytes, _) = prepared else {
        Issue.record("the request was not framed: \(prepared)")
        throw RPCError(.internal, "not framed")
    }
    var reader = FrameReader()
    reader.feed(bytes)
    return try #require(try reader.next())
}

/// What a server does with the frames of a direction: its zstd context and its field state.
private final class FrameDecoder {
    private let zstd = StreamDecompressor()
    private let fields = FieldDecoder()

    func decode(_ frame: Frame) throws -> [UInt8] {
        switch frame.type {
        case .message: frame.payload
        case .zstdStreamMessage:
            try zstd.decompress(frame.payload, accepted: [0: .plain], maxSize: defaultMaxFrameSize)
        case .fieldMessage: try fields.decode(frame.payload, maxSize: defaultMaxFrameSize)
        case .zstdFieldMessage:
            try fields.decode(
                try zstd.decompress(frame.payload, accepted: [0: .plain], maxSize: defaultMaxFrameSize),
                maxSize: defaultMaxFrameSize)
        default: throw RPCError(.internal, "frame of type \(frame.type)")
        }
    }
}

/// What a server sends: field-compressed messages of one direction, FIELD_MESSAGE payloads and the
/// ZSTD_FIELD_MESSAGE ones of the direction's zstd context.
private final class FieldSenderStub {
    private let encoder = FieldEncoder()
    private let zstd = StreamCompressor(dictionary: nil, level: 1)

    func fieldMessage(_ message: [UInt8]) -> [UInt8] {
        var payload: [UInt8] = []
        #expect(encoder.encode(message, into: &payload))
        return payload
    }

    func zstdFieldMessage(_ message: [UInt8]) -> [UInt8] {
        zstd.compress(fieldMessage(message))
    }
}

private let aField = encoded("a field-compressed message")

@Suite struct FieldWireTests {
    @Test func theNegotiationFieldsAreNumbered12And5() throws {
        #expect(
            RpcRequest(method: "/svc/m", fieldCompression: true).encode() == RpcRequest(method: "/svc/m").encode() + [
                0x60, 0x01,
            ])
        #expect(try RpcAnswer.decode([0x28, 0x01]).fieldCompression)
        #expect(try !RpcAnswer.decode([0x10, 0x01]).fieldCompression)
    }
}

@Suite struct FieldOfferTests {
    private struct Case: CustomStringConvertible {
        var description: String
        var traits: CompressionTraits
        var fieldsOff = false
        /// The budget's limit, or the default one.
        var limit: Int?
        var offers: Bool
        /// What the call holds of the budget before it compresses anything.
        var held: Int
    }

    @Test func aCallOffersWhatItCanDecodeAndHoldsTheBudgetForIt() {
        let step = fieldReservationStep
        let cases = [
            Case(
                description: "bidi", traits: streamTraits(.bidiStreaming), offers: true,
                held: decoderCost + fieldDecoderCost + step),
            Case(
                description: "fields off", traits: streamTraits(.bidiStreaming), fieldsOff: true, offers: false,
                held: decoderCost),
            Case(
                description: "droppable requests", traits: streamTraits(.bidiStreaming, requests: .droppable),
                offers: true, held: decoderCost + fieldDecoderCost),
            // A call whose responses stream offers field compression only with a decoder for them:
            // the server may send them field-compressed whatever this side leaves out.
            Case(
                description: "droppable responses", traits: streamTraits(.bidiStreaming, responses: .droppable),
                offers: false, held: 0),
            Case(
                description: "unreliable responses", traits: streamTraits(.bidiStreaming, responses: .unreliable),
                offers: false, held: 0),
            Case(
                description: "redacted responses", traits: streamTraits(.bidiStreaming, redactedResponses: true),
                offers: false, held: 0),
            // A call whose responses do not stream has none to decode, and offers for its requests.
            Case(description: "upload", traits: streamTraits(.clientStreaming), offers: true, held: step),
            Case(
                description: "upload with droppable responses",
                traits: streamTraits(.clientStreaming, responses: .droppable), offers: true, held: step),
            Case(
                description: "download", traits: streamTraits(.serverStreaming), offers: true,
                held: decoderCost + fieldDecoderCost),
            Case(description: "unary", traits: streamTraits(.unary), offers: false, held: 0),
            // Without room for the decoder of the responses the call offers none, as it cannot
            // decode what the server would send.
            Case(
                description: "no room for the field decoder", traits: streamTraits(.bidiStreaming),
                limit: decoderCost + fieldDecoderCost - 1, offers: false, held: decoderCost),
            // Without room for the first step of the encoder of the requests it still decodes the
            // responses, and offers for them.
            Case(
                description: "no room for the field encoder", traits: streamTraits(.bidiStreaming),
                limit: decoderCost + fieldDecoderCost + step - 1, offers: true, held: decoderCost + fieldDecoderCost),
            Case(
                description: "no room for the field encoder of an upload", traits: streamTraits(.clientStreaming),
                limit: step - 1, offers: false, held: 0),
        ]
        for test in cases {
            let budget = StreamBudget(limit: test.limit ?? defaultStreamCompressionMemory)
            let compression = makeCompression(test.traits, budget: budget, fields: !test.fieldsOff)
            #expect(compression.fieldCompression == test.offers, "\(test)")
            #expect(budget.inUse == test.held, "\(test)")
            #expect((compression.streamCompression != .none) == (test.traits.kind != .unary), "\(test)")
            compression.close()
            #expect(budget.inUse == 0, "\(test) after close")
        }
        // Without a budget, stream compression is off, and field compression with it.
        #expect(!makeCompression(streamTraits(.bidiStreaming), budget: nil).fieldCompression)
    }

    @Test func theChannelOptionTurnsFieldCompressionOff() async throws {
        for fields in [true, false] {
            let (channel, connection) = try makeChannel(ChannelOptions(fieldCompression: fields))
            let call = channel.bidiStream(streamBidiMethod)
            try await call.send(text("a"))
            let stream = await connection.accept()
            #expect(try await receiveRequest(stream).fields == fields)
            call.cancel()
        }
    }
}

@Suite struct FieldRequestTests {
    @Test func requestsAreFieldCompressedOnlyOnceTheAnswerSaysSo() throws {
        let budget = StreamBudget(limit: defaultStreamCompressionMemory)
        // With a flow, the call is not optimistic.
        let compression = makeCompression(streamTraits(.bidiStreaming), budget: budget, flow: true)
        let receiver = FrameDecoder()
        var types: [FrameType] = []
        for i in 0..<10 {
            if i == 4 {
                compression.learn(RpcAnswer(streamCompression: true, fieldCompression: true))
            }
            let payload = encoded("message \(i % 3)")
            let sent = try frame(compression.prepare(payload, generation: 0))
            types.append(sent.type)
            #expect(try receiver.decode(sent) == payload, "message \(i)")
        }
        // Per message before the answer, whose zstd context starts with the third message once the
        // answer enables it; field messages after it, zstd on top while it pays.
        #expect(types[0..<4] == [.message, .message, .message, .message])
        #expect(types[4] == .zstdFieldMessage)
        #expect(types[5...].allSatisfy { $0 == .fieldMessage || $0 == .zstdFieldMessage }, "\(types)")
        compression.close()
        #expect(budget.inUse == 0)
    }

    @Test func fieldMessagesNeedNoZstd() throws {
        let compression = makeCompression(streamTraits(.clientStreaming), flow: true)
        compression.learn(RpcAnswer(fieldCompression: true))
        let receiver = FrameDecoder()
        for i in 0..<6 {
            let payload = encoded("message \(i)")
            let sent = try frame(compression.prepare(payload, generation: 0))
            #expect(sent.type == .fieldMessage, "message \(i)")
            #expect(try receiver.decode(sent) == payload)
        }
    }

    @Test func anOptimisticCallSharesItsZstdContextWithItsFieldMessages() throws {
        let budget = StreamBudget(limit: defaultStreamCompressionMemory)
        let compression = makeCompression(streamTraits(.bidiStreaming), budget: budget)
        #expect(compression.streamCompression == .optimistic)
        let receiver = FrameDecoder()
        var types: [FrameType] = []
        var payloads: [[UInt8]] = []
        for i in 0..<12 {
            if i == 5 {
                // The answer accepts the call, and says it decodes field-compressed requests.
                compression.settle()
                compression.learn(RpcAnswer(streamCompression: true, fieldCompression: true))
            }
            let payload = encoded(record + "\(i)")
            guard case .frame(let bytes, _) = compression.prepare(payload, generation: 0) else {
                Issue.record("message \(i) was not framed")
                return
            }
            var reader = FrameReader()
            reader.feed(bytes)
            let sent = try #require(try reader.next())
            types.append(sent.type)
            payloads.append(payload)
            #expect(try receiver.decode(sent) == payload, "message \(i)")
        }
        // Optimistic zstd from the third message, field messages after the answer.
        #expect(types[0..<2] == [.message, .message])
        #expect(types[2..<5].allSatisfy { $0 == .zstdStreamMessage }, "\(types)")
        #expect(types[5...].allSatisfy { $0 == .fieldMessage || $0 == .zstdFieldMessage }, "\(types)")
        compression.close()
        #expect(budget.inUse == 0)
    }

    @Test func aMessageTheFieldEncoderDeclinesTravelsAnotherWayAndLeavesTheFieldState() throws {
        let compression = makeCompression(streamTraits(.clientStreaming), flow: true)
        compression.learn(RpcAnswer(fieldCompression: true))
        let receiver = FrameDecoder()
        var types: [FrameType] = []
        // The middle message has a varint longer than necessary, which field compression cannot
        // reproduce.
        for payload in [encoded("first"), [0x08, 0x81, 0x00], encoded("second")] {
            let sent = try frame(compression.prepare(payload, generation: 0))
            types.append(sent.type)
            #expect(try receiver.decode(sent) == payload)
        }
        #expect(types == [.fieldMessage, .message, .fieldMessage])
    }

    @Test func aPayloadPastTheFrameSizeStopsFieldCompression() throws {
        let budget = StreamBudget(limit: defaultStreamCompressionMemory)
        let compression = makeCompression(streamTraits(.clientStreaming), budget: budget, flow: true, maxFrameSize: 4)
        compression.learn(RpcAnswer(fieldCompression: true))
        #expect(budget.inUse == fieldReservationStep)
        var types: [FrameType] = []
        for i in 0..<3 {
            types.append(
                try frame(compression.prepare(encoded(String(repeating: "x", count: 3 + i)), generation: 0)).type)
        }
        // Too large for the frame: sent as a MESSAGE, and so are the messages after it, since the
        // sender's state now holds a message the receiver never saw.
        #expect(types == [.message, .message, .message])
        #expect(budget.inUse == 0)
    }

    @Test(arguments: [(40 * 1024, true), (1024 * 1024, false)])
    func aSenderReservesWhatItsStateHoldsInSteps(limit: Int, stops: Bool) throws {
        // Sixteen string fields of random values: their tables grow past the first step, which a
        // budget of 40 KiB has no room to follow with a second.
        var rng = FieldRandom(seed: 9)
        func randomMessage() -> [UInt8] {
            var message: [UInt8] = []
            for field in 1...16 {
                fieldLengthDelimited(
                    &message, UInt64(field), (0..<60).map { _ in UInt8(truncatingIfNeeded: rng.next()) })
            }
            return message
        }
        let budget = StreamBudget(limit: limit)
        let compression = makeCompression(streamTraits(.clientStreaming), budget: budget, flow: true)
        compression.learn(RpcAnswer(fieldCompression: true))
        #expect(budget.inUse == fieldReservationStep)
        var types: [FrameType] = []
        for _ in 0..<200 {
            types.append(try frame(compression.prepare(randomMessage(), generation: 0)).type)
            // The reservation is in whole steps, all of it given back once the sender stops.
            #expect(budget.inUse % fieldReservationStep == 0, "\(budget.inUse)")
        }
        #expect(types.first == .fieldMessage)
        let stopped = types.firstIndex(of: .message)
        if stops {
            let at = try #require(stopped, "the sender never stopped")
            #expect(types[at...].allSatisfy { $0 == .message })
            // Stopped, it holds nothing of the budget.
            #expect(budget.inUse == 0)
        } else {
            #expect(stopped == nil)
            #expect(budget.inUse > fieldReservationStep)
        }
        compression.close()
        #expect(budget.inUse == 0)
    }

    @Test func randomCallsRoundTrip() throws {
        for seed in UInt64(0)..<4 {
            var rng = FieldRandom(seed: seed)
            let compression = makeCompression(streamTraits(.bidiStreaming), flow: true)
            compression.learn(RpcAnswer(streamCompression: true, fieldCompression: true))
            let receiver = FrameDecoder()
            for i in 0..<150 {
                let payload = randomFieldMessage(&rng)
                let sent = try frame(compression.prepare(payload, generation: 0))
                #expect(try receiver.decode(sent) == payload, "seed \(seed), message \(i)")
            }
            compression.close()
        }
    }

    @Test func theGateTriesZstdAgainEvery32Messages() {
        var gate = FieldGate()
        let startsOn = gate.compress()
        #expect(startsOn)
        // Zstd that makes messages larger turns it off, and a probe tries it again.
        while gate.savings > 0 {
            gate.record(plain: 100, compressed: 104)
        }
        var skipped = 0
        while !gate.compress() { skipped += 1 }
        #expect(skipped == FieldGate.probeEvery)
        // Savings turn it on, and it stays on while they last.
        gate.record(plain: 100, compressed: 20)
        for _ in 0..<10 {
            let on = gate.compress()
            #expect(on)
            gate.record(plain: 100, compressed: 20)
        }
    }
}

@Suite(.timeLimit(.minutes(1)))
struct FieldCallTests {
    @Test func fieldCompressedResponsesDecodeAsTheyArrive() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.bidiStream(streamBidiMethod)
        try await call.send(text("go"))
        let stream = await connection.accept()
        let request = try await receiveRequest(stream)
        #expect(request.mode == StreamCompressionMode.optimistic.rawValue && request.fields)
        stream.send(FrameType.answer.rawValue, answer(streamCompression: true))
        let server = FieldSenderStub()
        // Field-compressed from the first message, ZSTD_FIELD_MESSAGE after FIELD_MESSAGE.
        for i in 0..<6 {
            let message = encoded(record + "\(i)")
            if i < 2 {
                stream.send(FrameType.fieldMessage.rawValue, server.fieldMessage(message))
            } else {
                stream.send(FrameType.zstdFieldMessage.rawValue, server.zstdFieldMessage(message))
            }
            #expect(try await call.receive() == text(record + "\(i)"))
        }
        stream.send(FrameType.status.rawValue, status(), end: true)
        await call.closeSend()
        #expect(try await call.receive() == nil)
        #expect(channel.streamBudget?.inUse == 0)
    }

    @Test func fieldCompressedRequestsStartWithTheMessageAfterTheAnswer() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.bidiStream(streamBidiMethod)
        let accepted = Task { await connection.accept() }
        try await call.send(text(record + "0"))
        let stream = await accepted.value
        _ = try await receiveRequest(stream)
        stream.send(FrameType.answer.rawValue, answer(streamCompression: true, fieldCompression: true))
        stream.send(FrameType.headers.rawValue, headersPayload([:]))
        // The call has read the answer once it reports the headers.
        _ = try await call.headers()
        for i in 1..<6 {
            try await call.send(text(record + "\(i)"))
        }
        await call.closeSend()
        let messages = try await receiveMessages(stream)
        #expect(messages.map(\.1) == (0..<6).map { record + "\($0)" })
        let field = FrameType.fieldMessage.rawValue
        let zstdField = FrameType.zstdFieldMessage.rawValue
        // The first message went before the answer, the second goes before the zstd context starts.
        #expect(messages.map(\.0).prefix(3) == [0, field, zstdField])
        #expect(messages.dropFirst().allSatisfy { $0.0 == field || $0.0 == zstdField }, "\(messages.map(\.0))")
        stream.send(FrameType.status.rawValue, status(), end: true)
        #expect(try await call.receive() == nil)
        #expect(channel.streamBudget?.inUse == 0)
    }

    @Test func aFieldMessageOnACallThatDidNotOfferItIsInternal() async throws {
        // A channel that turned field compression off.
        let (off, offConnection) = try makeChannel(ChannelOptions(fieldCompression: false))
        let download = off.serverStream(streamServerMethod, text("go"))
        let offStream = await offConnection.accept()
        offStream.send(FrameType.fieldMessage.rawValue, FieldSenderStub().fieldMessage(aField))
        let offError = try await #require(throws: RPCError.self) { try await download.receive() }
        #expect(offError.code == .internal)
        #expect(off.streamBudget?.inUse == 0)

        // A unary call has no streamed responses, so it never offers, nor takes ZSTD_FIELD_MESSAGE.
        for (type, payload) in [
            (FrameType.fieldMessage, FieldSenderStub().fieldMessage(aField)),
            (FrameType.zstdFieldMessage, FieldSenderStub().zstdFieldMessage(aField)),
        ] {
            let (channel, connection) = try makeChannel()
            let call = Task { try await channel.unary(plainUnaryMethod, text("x")) }
            let stream = await connection.accept()
            stream.send(type.rawValue, payload)
            let error = try await #require(throws: RPCError.self) { try await call.value }
            #expect(error.code == .internal, "\(type)")
        }
    }

    @Test func aCorruptFieldMessageEndsTheCall() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(streamServerMethod, text("go"))
        let stream = await connection.accept()
        stream.send(FrameType.fieldMessage.rawValue, [0xff, 0xff, 0xff])
        let error = try await #require(throws: RPCError.self) { try await call.receive() }
        #expect(error.code == .internal)
        #expect(await stream.clientStopCode() == 1)
        #expect(channel.streamBudget?.inUse == 0)
    }

    @Test func aMessageDeclaredPastTheLimitIsResourceExhausted() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(streamServerMethod, text("go"), options: CallOptions(maxFrameSize: 512))
        let stream = await connection.accept()
        // A string of 1000 bytes, which zstd shrinks to a few: the declared size is past the limit.
        let payload = FieldSenderStub().zstdFieldMessage(encoded(String(repeating: "a", count: 1000)))
        #expect(payload.count < 100)
        stream.send(FrameType.zstdFieldMessage.rawValue, payload)
        let error = try await #require(throws: RPCError.self) { try await call.receive() }
        #expect(error.code == .resourceExhausted)
    }

    @Test func aReplayedCallOffersAgainAndStartsFromEmptyFieldState() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.bidiStream(streamBidiMethod, options: CallOptions(timeout: .seconds(60)))
        let accepted = Task { await connection.accept() }
        try await call.send(text(record + "0"))
        let refused = await accepted.value
        let first = try await receiveRequest(refused)
        #expect(first.mode == StreamCompressionMode.optimistic.rawValue && first.fields)
        refused.send(FrameType.status.rawValue, refusedStatus(), end: true)

        let replay = await connection.accept()
        let replayed = try await receiveRequest(replay)
        #expect(replayed.mode == StreamCompressionMode.enabled.rawValue && replayed.fields)
        // The server answers the replay for field compression alone.
        replay.send(FrameType.answer.rawValue, answer(fieldCompression: true))
        replay.send(FrameType.headers.rawValue, headersPayload([:]))
        _ = try await call.headers()
        for i in 1..<4 {
            try await call.send(text(record + "\(i)"))
        }
        await call.closeSend()
        // The replayed message went per message; the others are field messages from the replay's
        // first, which a receiver with no state of its own decodes.
        let messages = try await receiveMessages(replay)
        #expect(messages.map(\.1) == (0..<4).map { record + "\($0)" })
        #expect(messages.map(\.0) == [0, 10, 10, 10])
        replay.send(FrameType.status.rawValue, status(), end: true)
        #expect(try await call.receive() == nil)
        #expect(channel.streamBudget?.inUse == 0)
    }
}
