// Priority updates on calls that also send on their flow: where a PRIORITY_UPDATE goes among the
// counts that end the requests, and that a message waiting for a message stream does not hold one
// back.

import Testing

@testable import TrevRPC

@Suite(.timeLimit(.minutes(1)))
struct FlowPriorityTests {
    @Test func anUpdateGoesAheadOfTheFlowsCountsAndTheEndOfTheRequests() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(unreliableMethod)
        try await call.send(text("a"))
        _ = await flows.datagrams(count: 1)
        let stream = await connection.accept()
        #expect(await stream.receiveFrame()?.type == FrameType.request.rawValue)
        call.setPriority(Priority(urgency: 1))
        await call.closeSend()
        let update = try #require(await stream.receiveFrame())
        #expect(update.type == FrameType.priorityUpdate.rawValue)
        let count = try #require(await stream.receiveFrame())
        #expect(count.type == FrameType.datagramCount.rawValue && count.payload == [1])
        #expect(await stream.receiveFrame() == nil)
    }

    @Test func anUpdatePendingAsTheRequestsCloseGoesAheadOfTheCounts() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(unreliableMethod)
        try await call.send(text("a"))
        _ = await flows.datagrams(count: 1)
        let stream = await connection.accept()
        #expect(await stream.receiveFrame()?.type == FrameType.request.rawValue)
        // The next message goes on the call's stream, and is held there, so the change waits for it,
        // and the end of the requests may take it.
        flows.refuseDatagrams()
        stream.holdWrites()
        let sending = Task { try await call.send(text("b")) }
        try await eventually("the send is held") { stream.heldWriters == 1 }
        call.setPriority(Priority(urgency: 1))
        let closing = Task { await call.closeSend() }
        try await eventually("the requests close") { call.core.priorityUpdatesClosed }
        stream.releaseWrites()
        try await sending.value
        await closing.value
        let message = try #require(await stream.receiveFrame())
        #expect(message.type == FrameType.message.rawValue && message.payload == encoded("b"))
        let update = try #require(await stream.receiveFrame())
        #expect(update.type == FrameType.priorityUpdate.rawValue)
        let count = try #require(await stream.receiveFrame())
        #expect(count.type == FrameType.datagramCount.rawValue && count.payload == [1])
        #expect(await stream.receiveFrame() == nil)
    }

    @Test func aMessageWaitingForAMessageStreamDoesNotHoldBackAnUpdate() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(droppableMethod)
        try await call.send(text("first"))
        let stream = await connection.accept()
        #expect(await stream.receiveFrame()?.type == FrameType.request.rawValue)
        #expect(await stream.receiveFrame()?.payload == encoded("first"))
        try await acceptMessageStreams(stream, call)
        // The next message waits for the server to allow another stream.
        flows.setCredit(0)
        let waiting = Task { try await call.send(text("waits")) }
        try await eventually("the message waits for a stream") { flows.streamWaiters > 0 }
        call.setPriority(Priority(urgency: 1))
        let update = try #require(await stream.receiveFrame())
        #expect(update.type == FrameType.priorityUpdate.rawValue)
        call.cancel()
        _ = await waiting.result
    }
}
