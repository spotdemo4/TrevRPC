// Datagram messages and message streams: the wire formats, and calls of droppable and unreliable
// methods against a scripted server whose connection has datagrams and unidirectional streams.

import SwiftProtobuf
import Synchronization
import Testing

@testable import TrevRPC

let unreliableMethod = MethodDescriptor<Text, Text>(
    path: "/test.Echo/Unreliable", kind: .bidiStreaming, requestDelivery: .unreliable, responseDelivery: .unreliable)
let droppableMethod = MethodDescriptor<Text, Text>(
    path: "/test.Echo/Droppable", kind: .bidiStreaming, requestDelivery: .droppable, responseDelivery: .droppable)
let unreliableResponsesMethod = MethodDescriptor<Text, Text>(
    path: "/test.Echo/Watch", kind: .serverStreaming, responseDelivery: .unreliable)

func makeFlowChannel(options: ChannelOptions = ChannelOptions()) throws -> (Channel, FakeConnection, FakeFlows) {
    let flows = FakeFlows()
    let connection = FakeConnection(flows: flows)
    let channel = try Channel(address: "localhost:1", dialer: FakeDialer(connection: connection), options: options)
    return (channel, connection, flows)
}

func answer(messageStreams: Bool) -> [UInt8] {
    var out = ProtoWriter()
    out.boolField(4, messageStreams)
    return out.bytes
}

func messageFrame(_ value: String) -> [UInt8] {
    encodeFrame(.message, encoded(value))
}

/// Answers a call's REQUEST with message streams and HEADERS, then echoes one message on the stream,
/// so that once the client received it, it has read the ANSWER.
func acceptMessageStreams(_ stream: FakeStream, _ call: BidiStreamingCall<Text, Text>) async throws {
    stream.send(FrameType.answer.rawValue, answer(messageStreams: true))
    stream.send(FrameType.headers.rawValue)
    stream.send(FrameType.message.rawValue, encoded("ready"))
    let ready = try await call.receive()
    #expect(ready?.value == "ready")
}

@Suite struct FlowWireTests {
    @Test func aDatagramsMessageFramesMustFillItExactly() {
        var datagram = encodeDatagram(flow: 7, frame: messageFrame("a"))
        appendFrame(.headers, [1, 2], to: &datagram)
        Varint.append(0x21, to: &datagram)
        Varint.append(1, to: &datagram)
        datagram.append(9)
        datagram += messageFrame("b")
        let (flow, start) = datagramFlow(datagram)!
        #expect(flow == 7)
        let frames = datagramFrames(datagram, from: start)?.map { $0.frame.payload }
        #expect(frames == [encoded("a"), encoded("b")])
        // A length past the end, or a ZSTD_STREAM_MESSAGE, FIELD_MESSAGE or ZSTD_FIELD_MESSAGE, drops
        // it whole.
        #expect(datagramFrames(Array(datagram.dropLast()), from: start) == nil)
        for type in [FrameType.zstdStreamMessage, .fieldMessage, .zstdFieldMessage] {
            var streamCompressed = encodeDatagram(flow: 7, frame: messageFrame("a"))
            appendFrame(type, [1], to: &streamCompressed)
            #expect(datagramFrames(streamCompressed, from: start) == nil, "\(type)")
        }
        #expect(datagramFlow([0, 0]) == nil)
    }

    @Test func aMessageStreamIsReadInPiecesSkippingUnknownFrames() {
        var bytes = encodeMessageStream(flow: 300, frame: [])
        Varint.append(0x40, to: &bytes)
        Varint.append(3, to: &bytes)
        bytes += [1, 2, 3]
        bytes += messageFrame("hello")
        var reader = MessageStreamReader()
        for byte in bytes.prefix(2) {
            #expect(reader.feed([byte]) == nil)
        }
        #expect(reader.flow == nil)
        #expect(reader.feed([bytes[2]]) == nil)
        #expect(reader.flow == 300)
        reader.maxFrameSize = 100
        for byte in bytes.dropFirst(3) {
            #expect(reader.feed([byte]) == nil)
        }
        #expect(reader.finish() == .received(Frame(type: .message, payload: encoded("hello"))))
    }

    @Test func aMessageStreamThatBreaksTheFormatIsReportedAsSoonAsItIsKnown() {
        func read(_ bytes: [UInt8], limit: Int = 100) -> MessageStreamResult {
            var reader = MessageStreamReader()
            reader.maxFrameSize = limit
            return reader.feed(bytes) ?? reader.finish()
        }
        #expect(read([0x21, 1]) == .ignored)
        #expect(read([0, 0]) == .ignored)
        #expect(read([0]) == .ignored)
        #expect(read(encodeMessageStream(flow: 1, frame: [])) == .invalid("no message"))
        #expect(
            read(encodeMessageStream(flow: 1, frame: messageFrame("a") + messageFrame("b")))
                == .invalid("more than one message"))
        #expect(read(encodeMessageStream(flow: 1, frame: encodeFrame(.headers, []))) == .invalid("frame of type 2"))
        // A message that needs the call's own stream, whose context it carries, fails the call.
        #expect(
            read(encodeMessageStream(flow: 1, frame: encodeFrame(.fieldMessage, [0]))) == .invalid("frame of type 10"))
        #expect(
            read(encodeMessageStream(flow: 1, frame: encodeFrame(.zstdFieldMessage, [0])))
                == .invalid("frame of type 11"))
        #expect(
            read(encodeMessageStream(flow: 1, frame: Array(messageFrame("abc").dropLast())))
                == .invalid("truncated frame"))
        // The declared length is checked before the payload arrives.
        var reader = MessageStreamReader()
        reader.maxFrameSize = 4
        #expect(
            reader.feed(encodeMessageStream(flow: 1, frame: [0, 5]))
                == .overLimit("frame of 5 bytes exceeds the 4-byte limit"))
    }
}

@Suite struct FlowCallTests {
    @Test func aCallOfAnUnreliableMethodGetsAFlowOfItsOwnAndOffersMessageStreams() async throws {
        let (channel, connection, _) = try makeFlowChannel()
        var calls: [BidiStreamingCall<Text, Text>] = []
        for (method, flow) in [(unreliableMethod, 1), (droppableMethod, 2), (bidiMethod, 0), (unreliableMethod, 3)] {
            calls.append(channel.bidiStream(method))
            let stream = await connection.accept()
            let request = try #require(await stream.receiveFrame())
            #expect(
                request.payload
                    == RpcRequest(
                        method: method.path, kind: .bidiStreaming, datagramFlow: UInt64(flow), messageStreams: flow != 0
                    ).encode())
        }
    }

    @Test func withoutDatagramsAndUnidirectionalStreamsEveryMessageGoesOnTheStream() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.bidiStream(unreliableMethod)
        try await call.send(text("a"))
        await call.closeSend()
        let stream = await connection.accept()
        let request = try #require(await stream.receiveFrame())
        #expect(request.payload == RpcRequest(method: unreliableMethod.path, kind: .bidiStreaming).encode())
        let message = try #require(await stream.receiveFrame())
        #expect(message.type == FrameType.message.rawValue && message.payload == encoded("a"))
        #expect(await stream.receiveFrame() == nil)
    }

    @Test func smallUnreliableRequestsTravelAsDatagramsAndTheEndCountsThem() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(unreliableMethod)
        try await call.send(text("a"))
        try await call.send(text("b"))
        await call.closeSend()
        let datagrams = await flows.datagrams(count: 2)
        #expect(
            datagrams == [
                encodeDatagram(flow: 1, frame: messageFrame("a")), encodeDatagram(flow: 1, frame: messageFrame("b")),
            ])
        let stream = await connection.accept()
        #expect(await stream.receiveFrame()?.type == FrameType.request.rawValue)
        let count = try #require(await stream.receiveFrame())
        #expect(count.type == FrameType.datagramCount.rawValue && count.payload == [2])
        #expect(await stream.receiveFrame() == nil)
    }

    @Test func aDatagramTheStackRefusesGoesOnTheStreamAndIsNotCounted() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        flows.refuseDatagrams()
        let call = channel.bidiStream(unreliableMethod)
        try await call.send(text("a"))
        await call.closeSend()
        let stream = await connection.accept()
        #expect(await stream.receiveFrame()?.type == FrameType.request.rawValue)
        let message = try #require(await stream.receiveFrame())
        #expect(message.type == FrameType.message.rawValue && message.payload == encoded("a"))
        #expect(await stream.receiveFrame() == nil)
    }

    @Test func anUnreliableRequestTooLargeForADatagramGoesOnAMessageStreamOnceAnswered() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        flows.setMaxDatagramSize(8)
        let call = channel.bidiStream(unreliableMethod)
        // Before the ANSWER, on the call's stream.
        try await call.send(text("early"))
        let stream = await connection.accept()
        #expect(await stream.receiveFrame()?.type == FrameType.request.rawValue)
        let early = try #require(await stream.receiveFrame())
        #expect(early.type == FrameType.message.rawValue && early.payload == encoded("early"))
        try await acceptMessageStreams(stream, call)
        try await call.send(text("large"))
        let messageStream = await flows.acceptStream()
        #expect(await messageStream.receiveAll() == encodeMessageStream(flow: 1, frame: messageFrame("large")))
        await call.closeSend()
        let count = try #require(await stream.receiveFrame())
        #expect(count.type == FrameType.streamCount.rawValue && count.payload == [1])
        #expect(await stream.receiveFrame() == nil)
    }

    @Test func supersedeResetsTheMessageStreamsStillBeingWrittenAndLeavesThemUncounted() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(droppableMethod)
        try await call.send(text("first"))
        let stream = await connection.accept()
        #expect(await stream.receiveFrame()?.type == FrameType.request.rawValue)
        #expect(await stream.receiveFrame()?.payload == encoded("first"))
        try await acceptMessageStreams(stream, call)
        flows.holdNewStreams(true)
        try await call.send(text("stale"))
        let stale = await flows.acceptStream()
        flows.holdNewStreams(false)
        call.supersedeRequests()
        #expect(await stale.clientResetCode() == cancelCode)
        try await call.send(text("fresh"))
        let fresh = await flows.acceptStream()
        #expect(await fresh.receiveAll() == encodeMessageStream(flow: 1, frame: messageFrame("fresh")))
        // A stream whose end went out is never reset.
        call.supersedeRequests()
        await call.closeSend()
        #expect(fresh.clientReset == nil)
        let count = try #require(await stream.receiveFrame())
        #expect(count.type == FrameType.streamCount.rawValue && count.payload == [1])
        #expect(await stream.receiveFrame() == nil)
    }

    /// Opens a call whose server accepted message streams, and sends a message with each of
    /// `options` while the streams hold their writes, so that every message is still being written.
    /// Returns the call, the server's side and the message streams, in the order they were sent.
    private func sendHeld(_ options: [MessageOptions]) async throws
        -> (BidiStreamingCall<Text, Text>, FakeStream, FakeFlows, [FakeStream])
    {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(droppableMethod)
        try await call.send(text("first"))
        let stream = await connection.accept()
        #expect(await stream.receiveFrame()?.type == FrameType.request.rawValue)
        #expect(await stream.receiveFrame()?.payload == encoded("first"))
        try await acceptMessageStreams(stream, call)
        flows.holdNewStreams(true)
        var streams: [FakeStream] = []
        for (index, options) in options.enumerated() {
            try await call.send(text("m\(index)"), options: options)
            streams.append(await flows.acceptStream())
        }
        flows.holdNewStreams(false)
        return (call, stream, flows, streams)
    }

    /// Which of `streams` the client reset, once the supersede returned.
    private func reset(_ streams: [FakeStream]) -> [Bool] {
        streams.map { $0.clientReset != nil }
    }

    @Test func supersedingBeforeAGroupSparesTheNewerGroupsMessages() async throws {
        let (call, _, _, streams) = try await sendHeld([
            MessageOptions(group: 1), MessageOptions(group: 2), MessageOptions(group: 1, layer: 3),
            MessageOptions(group: 3),
        ])
        call.supersedeRequests(.beforeGroup(2))
        #expect(reset(streams) == [true, false, true, false])
        #expect(streams[0].clientReset == cancelCode)
        for stream in streams { stream.releaseWrites() }
        let kept = [streams[1], streams[3]]
        #expect(await kept[0].receiveAll() == encodeMessageStream(flow: 1, frame: messageFrame("m1")))
        #expect(await kept[1].receiveAll() == encodeMessageStream(flow: 1, frame: messageFrame("m3")))
        await call.closeSend()
    }

    @Test func supersedingFromALayerSparesTheLowerLayersInEveryGroup() async throws {
        let (call, _, _, streams) = try await sendHeld([
            MessageOptions(group: 1), MessageOptions(group: 1, layer: 1), MessageOptions(group: 2, layer: 2),
            MessageOptions(group: 2, layer: 0), MessageOptions(group: 3, layer: 255),
        ])
        call.supersedeRequests(.fromLayer(2))
        #expect(reset(streams) == [false, false, true, false, true])
        // Layer 0 selects every message.
        call.supersedeRequests(.fromLayer(0))
        #expect(reset(streams) == [true, true, true, true, true])
    }

    @Test func aSupersedeWithSeveralFiltersAbandonsWhatAnyOfThemSelects() async throws {
        let (call, _, _, streams) = try await sendHeld([
            MessageOptions(group: 1, layer: 0), MessageOptions(group: 1, layer: 2), MessageOptions(group: 2, layer: 0),
            MessageOptions(group: 2, layer: 2),
        ])
        call.supersedeRequests(.beforeGroup(2), .fromLayer(2))
        #expect(reset(streams) == [true, true, false, true])
    }

    @Test func aSupersedeWithoutFiltersAbandonsEveryMessageWhateverItsOptions() async throws {
        let (call, _, _, streams) = try await sendHeld([
            MessageOptions(), MessageOptions(group: 9, layer: 0), MessageOptions(group: 5, layer: 7),
        ])
        call.supersedeRequests()
        #expect(reset(streams) == [true, true, true])
    }

    @Test func aSupersedeThatSelectsNothingResetsNothingAndLeavesTheStreamsCounted() async throws {
        let (call, stream, _, streams) = try await sendHeld([
            MessageOptions(group: 4), MessageOptions(group: 4, layer: 1),
        ])
        call.supersedeRequests(.beforeGroup(4), .beforeGroup(0))
        #expect(reset(streams) == [false, false])
        for stream in streams { stream.releaseWrites() }
        for stream in streams { _ = await stream.receiveAll() }
        await call.closeSend()
        let count = try #require(await stream.receiveFrame())
        #expect(count.type == FrameType.streamCount.rawValue && count.payload == [2])
    }

    @Test func aSupersedeCountsOnlyTheStreamsItLeftWhenTheDirectionEnds() async throws {
        let (call, stream, _, streams) = try await sendHeld([
            MessageOptions(group: 1), MessageOptions(group: 2), MessageOptions(group: 1),
        ])
        call.supersedeRequests(.beforeGroup(2))
        for stream in streams { stream.releaseWrites() }
        _ = await streams[1].receiveAll()
        await call.closeSend()
        let count = try #require(await stream.receiveFrame())
        #expect(count.type == FrameType.streamCount.rawValue && count.payload == [1])
    }

    /// Sends a message with `options` once the call has the most message streams open, so that it
    /// waits for a stream, and supersedes with `filters` while it does. Returns how many message
    /// streams the call opened once its send ended.
    private func opened(afterSuperseding filters: [SupersedeFilter], _ options: MessageOptions) async throws -> Int {
        let (call, _, flows, streams) = try await sendHeld(
            Array(repeating: MessageOptions(group: 1), count: messageStreamLimit))
        let waiting = Task { try await call.send(text("waits"), options: options) }
        // Once the send waits for a stream, its message is the one a supersede from now on may drop.
        let sender = try #require(call.core.flowSender)
        while sender.waiterCount == 0 { await Task.yield() }
        switch filters.count {
        case 0: call.supersedeRequests()
        case 1: call.supersedeRequests(filters[0])
        default: call.supersedeRequests(filters[0], filters[1])
        }
        for stream in streams { stream.releaseWrites() }
        try await waiting.value
        return flows.openedStreams
    }

    @Test func aMessageWaitingForAStreamIsDroppedOnlyWhenTheSupersedeSelectsIt() async throws {
        let limit = messageStreamLimit
        #expect(try await opened(afterSuperseding: [.beforeGroup(2)], MessageOptions(group: 1)) == limit)
        #expect(try await opened(afterSuperseding: [.beforeGroup(2)], MessageOptions(group: 2)) == limit + 1)
        #expect(try await opened(afterSuperseding: [.fromLayer(1)], MessageOptions(group: 1, layer: 1)) == limit)
        #expect(try await opened(afterSuperseding: [.fromLayer(1)], MessageOptions(group: 1, layer: 0)) == limit + 1)
        #expect(try await opened(afterSuperseding: [], MessageOptions(group: 7, layer: 7)) == limit)
    }

    @Test func aMessageSentAfterASupersedeIsNotAffectedWhateverItsOptions() async throws {
        let (call, stream, _, _) = try await sendHeld([MessageOptions(group: 1)])
        call.supersedeRequests()
        try await call.send(text("after"), options: MessageOptions(group: 0, layer: 5))
        await call.closeSend()
        let count = try #require(await stream.receiveFrame())
        #expect(count.type == FrameType.streamCount.rawValue && count.payload == [1])
    }

    @Test func aSupersedeBeforeAGroupAlsoDropsTheOlderGroupsMessagesSentAfterIt() async throws {
        let (call, stream, flows, _) = try await sendHeld([])
        call.supersedeRequests(.beforeGroup(3))
        // A lower group later, the other filters and a supersede without filters leave the floor.
        call.supersedeRequests(.beforeGroup(1))
        call.supersedeRequests(.fromLayer(0))
        call.supersedeRequests()
        // The older groups' messages, and an untagged one, are dropped without a stream and their
        // sends succeed; those of group 3 and later go out.
        let sent = [
            MessageOptions(group: 2), MessageOptions(), MessageOptions(group: 3), MessageOptions(group: 2, layer: 1),
            MessageOptions(group: 4),
        ]
        for (index, options) in sent.enumerated() { try await call.send(text("m\(index)"), options: options) }
        #expect(flows.openedStreams == 2)
        #expect(await flows.acceptStream().receiveAll() == encodeMessageStream(flow: 1, frame: messageFrame("m2")))
        #expect(await flows.acceptStream().receiveAll() == encodeMessageStream(flow: 1, frame: messageFrame("m4")))
        await call.closeSend()
        let count = try #require(await stream.receiveFrame())
        #expect(count.type == FrameType.streamCount.rawValue && count.payload == [2])
    }

    @Test func aSupersedeWithoutAGroupFilterSetsNoFloor() async throws {
        let (call, _, flows, _) = try await sendHeld([])
        call.supersedeRequests(.fromLayer(1))
        call.supersedeRequests()
        try await call.send(text("untagged"))
        try await call.send(text("old"), options: MessageOptions(group: 0, layer: 3))
        #expect(flows.openedStreams == 2)
    }

    @Test func aMessageTheStackRefusedAsADatagramKeepsItsTagOnTheMessageStream() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        flows.refuseDatagrams()
        let call = channel.bidiStream(unreliableMethod)
        try await call.send(text("first"))
        let stream = await connection.accept()
        try await acceptMessageStreams(stream, call)
        call.supersedeRequests(.beforeGroup(2))
        try await call.send(text("old"), options: MessageOptions(group: 1))
        #expect(flows.openedStreams == 0)
        try await call.send(text("new"), options: MessageOptions(group: 2))
        #expect(flows.openedStreams == 1)
    }

    @Test func aMessageOfAnOlderGroupDoesNotWaitForAFreeStreamAfterTheSupersede() async throws {
        let (call, _, flows, streams) = try await sendHeld(
            Array(repeating: MessageOptions(group: 5), count: messageStreamLimit))
        call.supersedeRequests(.beforeGroup(3))
        // Every slot is taken by streams the supersede spared, yet this send returns at once.
        try await call.send(text("old"), options: MessageOptions(group: 1))
        #expect(flows.openedStreams == messageStreamLimit)
        #expect(reset(streams) == Array(repeating: false, count: messageStreamLimit))
        // A message of a group that is not below the floor waits for a slot.
        let waiting = Task { try await call.send(text("current"), options: MessageOptions(group: 3)) }
        let sender = try #require(call.core.flowSender)
        while sender.waiterCount == 0 { await Task.yield() }
        for stream in streams { stream.releaseWrites() }
        try await waiting.value
        #expect(flows.openedStreams == messageStreamLimit + 1)
    }

    @Test func aMessageWaitingForStreamCreditIsDroppedWhenASupersedeRaisesTheFloorPastIt() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(droppableMethod)
        try await call.send(text("first"))
        let stream = await connection.accept()
        try await acceptMessageStreams(stream, call)
        flows.setCredit(0)
        let waiting = Task { try await call.send(text("old"), options: MessageOptions(group: 1)) }
        while flows.streamWaiters == 0 { await Task.yield() }
        call.supersedeRequests(.beforeGroup(2))
        try await waiting.value
        #expect(flows.openedStreams == 0)
        // Credit that comes afterwards is not spent on it.
        flows.setCredit(1)
        try await call.send(text("new"), options: MessageOptions(group: 2))
        #expect(flows.openedStreams == 1)
    }

    /// Opens a call of the droppable method with `priority`, whose server accepted message streams.
    private func answeredCall(priority: Priority?) async throws -> (BidiStreamingCall<Text, Text>, FakeFlows) {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(droppableMethod, options: CallOptions(priority: priority))
        try await call.send(text("first"))
        let stream = await connection.accept()
        try await acceptMessageStreams(stream, call)
        return (call, flows)
    }

    @Test func aMessageStreamTakesItsMessagesUrgencyWithTheCallsIncrementalFlag() async throws {
        let (call, flows) = try await answeredCall(priority: Priority(urgency: 5, incremental: false))
        try await call.send(text("a"), options: MessageOptions(urgency: 1))
        try await call.send(text("b"), options: MessageOptions(urgency: 0))
        // An urgency above 7 counts as 7, as a call's does.
        try await call.send(text("c"), options: MessageOptions(urgency: 200))
        // Without one the stream takes the call's priority, whatever the message's other options.
        try await call.send(text("d"), options: MessageOptions(group: 1, layer: 1))
        try await call.send(text("e"))
        #expect(
            flows.openedPriorities == [
                Priority(urgency: 1), Priority(urgency: 0), Priority(urgency: 7), Priority(urgency: 5),
                Priority(urgency: 5),
            ])
    }

    @Test func theIncrementalFlagOfAMessageStreamIsTheCallsAndAnUnprioritizedCallRanksIncremental() async throws {
        let (incrementalCall, incrementalFlows) = try await answeredCall(
            priority: Priority(urgency: 6, incremental: true))
        try await incrementalCall.send(text("a"), options: MessageOptions(urgency: 2))
        #expect(incrementalFlows.openedPriorities == [Priority(urgency: 2, incremental: true)])

        let (call, flows) = try await answeredCall(priority: nil)
        try await call.send(text("a"), options: MessageOptions(urgency: 2))
        try await call.send(text("b"))
        #expect(flows.openedPriorities == [Priority(urgency: 2, incremental: true), nil])
    }

    @Test func aChangeOfTheCallsPriorityMovesTheMessagesWithoutAnUrgencyOfTheirOwnOnly() async throws {
        let (call, flows) = try await answeredCall(priority: Priority(urgency: 5, incremental: false))
        try await call.send(text("a"), options: MessageOptions(urgency: 2))
        try await call.send(text("b"))
        call.setPriority(Priority(urgency: 6, incremental: true))
        try await call.send(text("c"), options: MessageOptions(urgency: 2))
        try await call.send(text("d"))
        #expect(
            flows.openedPriorities == [
                Priority(urgency: 2), Priority(urgency: 5), Priority(urgency: 2, incremental: true),
                Priority(urgency: 6, incremental: true),
            ])
    }

    @Test func aMessageWaitingForAFreeStreamTakesTheCallsPriorityOfWhenItGetsOne() async throws {
        for urgency in [nil, 2] as [UInt8?] {
            let (channel, connection, flows) = try makeFlowChannel()
            let call = channel.bidiStream(droppableMethod, options: CallOptions(priority: Priority(urgency: 5)))
            try await call.send(text("first"))
            try await acceptMessageStreams(await connection.accept(), call)
            flows.holdNewStreams(true)
            for index in 0..<messageStreamLimit { try await call.send(text("m\(index)")) }
            let waiting = Task { try await call.send(text("waits"), options: MessageOptions(urgency: urgency)) }
            let sender = try #require(call.core.flowSender)
            while sender.waiterCount == 0 { await Task.yield() }
            call.setPriority(Priority(urgency: 6, incremental: true))
            flows.holdNewStreams(false)
            for _ in 0..<messageStreamLimit { await flows.acceptStream().releaseWrites() }
            try await waiting.value
            let last = try #require(flows.openedPriorities.last)
            #expect(
                last
                    == (urgency.map { Priority(urgency: UInt32($0), incremental: true) }
                        ?? Priority(urgency: 6, incremental: true)))
        }
    }

    @Test func aMessageWithAnUrgencyOfItsOwnIsAcceptedWhereItHasNoMessageStream() async throws {
        // A datagram, and the call's stream, ignore it as they ignore the tag.
        let (channel, _, flows) = try makeFlowChannel()
        let call = channel.bidiStream(unreliableMethod)
        try await call.send(text("a"), options: MessageOptions(urgency: 0))
        #expect(await flows.datagrams(count: 1).count == 1)
        let (plain, plainConnection) = try makeChannel()
        let onStream = plain.bidiStream(droppableMethod)
        try await onStream.send(text("b"), options: MessageOptions(urgency: 3))
        let stream = await plainConnection.accept()
        _ = await stream.receiveFrame()
        let message = try #require(await stream.receiveFrame())
        #expect(message.type == FrameType.message.rawValue && message.payload == encoded("b"))
    }

    @Test func aMessageThatWaitsForStreamCreditEndsWithTheCall() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(droppableMethod)
        try await call.send(text("first"))
        let stream = await connection.accept()
        try await acceptMessageStreams(stream, call)
        flows.setCredit(0)
        let send = Task { try await call.send(text("waits")) }
        call.cancel()
        let result = await send.result
        #expect(throws: RPCError.self) { try result.get() }
        #expect(flows.openedStreams == 0)
    }

    @Test func datagramMessagesWaitForTheHeadersThenJoinTheResponsesInArrivalOrder() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.serverStream(unreliableResponsesMethod, text("go"))
        let stream = await connection.accept()
        #expect(await stream.receiveFrame()?.type == FrameType.request.rawValue)
        flows.sendToClient(encodeDatagram(flow: 1, frame: messageFrame("d1")))
        let held = call.core.queuedMessages
        #expect(held == 0)
        stream.send(FrameType.headers.rawValue)
        stream.send(FrameType.message.rawValue, encoded("s1"))
        #expect(try await call.receive()?.value == "d1")
        #expect(try await call.receive()?.value == "s1")
        // Datagrams of other flows, and malformed ones, are dropped.
        flows.sendToClient(encodeDatagram(flow: 2, frame: messageFrame("other")))
        flows.sendToClient(Array(encodeDatagram(flow: 1, frame: messageFrame("cut")).dropLast()))
        flows.sendToClient(encodeDatagram(flow: 1, frame: messageFrame("d2")))
        #expect(try await call.receive()?.value == "d2")
        stream.send(FrameType.datagramCount.rawValue, [4])
        stream.send(FrameType.status.rawValue, status(), end: true)
        #expect(try await call.receive() == nil)
    }

    @Test func theDatagramsHeldBeforeTheHeadersAreBounded() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.serverStream(unreliableResponsesMethod, text("go"))
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        for index in 0..<200 {
            flows.sendToClient(encodeDatagram(flow: 1, frame: messageFrame("\(index)")))
        }
        stream.send(FrameType.headers.rawValue)
        stream.send(FrameType.datagramCount.rawValue, Varint.encode(200))
        stream.send(FrameType.status.rawValue, status(), end: true)
        var received = 0
        while try await call.receive() != nil {
            received += 1
        }
        #expect(received == heldDatagramMessages)
    }

    @Test func theResponsesWaitForTheDatagramsTheirCountAnnouncedButNotLong() async throws {
        let (channel, connection, _) = try makeFlowChannel()
        let call = channel.serverStream(unreliableResponsesMethod, text("go"))
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        stream.send(FrameType.headers.rawValue)
        let start = ContinuousClock.now
        stream.send(FrameType.datagramCount.rawValue, [1])
        stream.send(FrameType.status.rawValue, status(), end: true)
        #expect(try await call.receive() == nil)
        let waited = ContinuousClock.now - start
        #expect(waited >= datagramCountWait)
    }

    @Test func aResponseMessageStreamIsDeliveredAndTheEndWaitsForTheStreamsItsCountAnnounced() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(droppableMethod)
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        stream.send(FrameType.headers.rawValue)
        let first = flows.openToClient()
        first.sendRaw(encodeMessageStream(flow: 1, frame: messageFrame("m1")), end: true)
        #expect(try await call.receive()?.value == "m1")
        // The second stream's end comes after the STATUS that counts it.
        let second = flows.openToClient()
        second.sendRaw(encodeMessageStream(flow: 1, frame: messageFrame("m2")))
        stream.send(FrameType.streamCount.rawValue, [2])
        stream.send(FrameType.status.rawValue, status(), end: true)
        try await eventually("the end waits for the stream its count announced") {
            call.core.responseIntake?.isAwaitingStreams == true
        }
        second.sendRaw([], end: true)
        #expect(try await call.receive()?.value == "m2")
        #expect(try await call.receive() == nil)
    }

    @Test func aResetMessageStreamIsDroppedAndAnInvalidOneFailsTheCall() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(droppableMethod)
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        stream.send(FrameType.headers.rawValue)
        let reset = flows.openToClient()
        reset.sendRaw(Array(encodeMessageStream(flow: 1, frame: messageFrame("gone")).dropLast()))
        reset.reset(cancelCode)
        let invalid = flows.openToClient()
        invalid.sendRaw(encodeMessageStream(flow: 1, frame: messageFrame("a") + messageFrame("b")), end: true)
        let error = await #expect(throws: RPCError.self) { _ = try await call.receive() }
        #expect(error?.code == .internal)
        #expect(error?.message == "invalid message stream: more than one message")
    }

    @Test func streamsOfNoCallAreStopped() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(droppableMethod)
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        let unknownType = flows.openToClient()
        unknownType.sendRaw([0x21, 1])
        let unknownFlow = flows.openToClient()
        unknownFlow.sendRaw(encodeMessageStream(flow: 9, frame: messageFrame("x")))
        #expect(await unknownType.clientStopCode() == cancelCode)
        #expect(await unknownFlow.clientStopCode() == cancelCode)
        _ = call
    }

    @Test func aCallReadsAtMostSixteenMessageStreamsAtOnce() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(droppableMethod)
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        stream.send(FrameType.headers.rawValue)
        // Each stream's type and flow ID arrive, which hand it to the call, but not its message.
        let bytes = encodeMessageStream(flow: 1, frame: messageFrame("m"))
        var streams: [FakeStream] = []
        for _ in 0...messageStreamLimit {
            let opened = flows.openToClient()
            opened.sendRaw(Array(bytes.prefix(2)))
            streams.append(opened)
        }
        try await eventually("every stream is read") { streams.allSatisfy { $0.unread == 0 } }
        // The call reads sixteen of them, and leaves the rest of the other unread.
        for stream in streams {
            stream.sendRaw(Array(bytes.dropFirst(2).prefix(2)))
        }
        try await eventually("the limit's worth of streams is read") {
            streams.filter { $0.unread == 0 }.count == messageStreamLimit
        }
        try await eventually("the seventeenth stream waits for a slot") {
            call.core.responseIntake?.queuedStreams == 1
        }
        let waiting = streams.filter { $0.unread > 0 }.count
        #expect(waiting == 1)
        for stream in streams {
            stream.sendRaw(Array(bytes.dropFirst(4)), end: true)
        }
        for _ in streams {
            #expect(try await call.receive()?.value == "m")
        }
    }

    @Test func aCallThatEndsStopsTheMessageStreamsItIsReading() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(droppableMethod)
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        let open = flows.openToClient()
        open.sendRaw(Array(encodeMessageStream(flow: 1, frame: messageFrame("m")).prefix(3)))
        try await eventually("the partial stream is read") { open.unread == 0 }
        call.cancel()
        #expect(await open.clientStopCode() == cancelCode)
    }
}
