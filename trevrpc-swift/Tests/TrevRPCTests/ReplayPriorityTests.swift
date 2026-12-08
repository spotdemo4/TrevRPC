// Priority changes on an optimistic call the server refuses: the replay's REQUEST carries the
// latest priority, so no update that was pending, or lost with the refused stream, follows it.

import Testing

@testable import TrevRPC

/// The priority a REQUEST carries, if any.
private func requestPriority(_ payload: [UInt8]) throws -> RpcPriority? {
    var reader = ProtoReader(payload)
    var priority: RpcPriority?
    while let field = try reader.next() {
        if field.number == 10 { priority = try RpcPriority.decode(try field.value.bytes()) }
    }
    return priority
}

@Suite(.timeLimit(.minutes(1)))
struct ReplayPriorityTests {
    @Test func aReplayedRequestCarriesTheLatestPriorityAndNoStaleUpdate() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.clientStream(streamClientMethod)
        try await call.send(text("a"))
        let refused = await connection.accept()
        let first = try #require(await refused.receiveFrame())
        #expect(try requestPriority(first.payload) == nil)
        #expect(try SentRequest(first.payload).mode == StreamCompressionMode.optimistic.rawValue)
        // The change goes out on the stream the server is about to refuse.
        call.setPriority(Priority(urgency: 1))
        var frame = await refused.receiveFrame()
        while let next = frame, next.type != FrameType.priorityUpdate.rawValue {
            frame = await refused.receiveFrame()
        }
        #expect(frame?.type == FrameType.priorityUpdate.rawValue)
        refused.send(3, refusedStatus(), end: true)
        let replay = await connection.accept()
        let request = try #require(await replay.receiveFrame())
        #expect(request.type == FrameType.request.rawValue)
        #expect(try requestPriority(request.payload) == RpcPriority(urgency: 1))
        let opened = replay.priority
        #expect(opened == Priority(urgency: 1))
        await call.core.closeSend()
        // Only the kept request follows: no PRIORITY_UPDATE.
        #expect(try await receiveMessages(replay).map(\.1) == ["a"])
        replay.send(0, encoded("done"))
        replay.send(3, status(), end: true)
        #expect(try await call.closeAndReceive() == text("done"))
    }
}
