// Priority updates against a scripted server: the PRIORITY_UPDATE frames calls write, in order with
// their requests, and the request FIN a server-streaming call holds back for them.

import Testing

@testable import TrevRPC

private let background = Priority(urgency: 6, incremental: true)
private let urgent = Priority(urgency: 1)

private func update(_ priority: Priority) -> (type: UInt64, payload: [UInt8]) {
    (FrameType.priorityUpdate.rawValue, priority.wire.encode())
}

/// Reads the next frame the client wrote and checks it is `expected`.
private func expectFrame(
    _ stream: FakeStream, _ expected: (type: UInt64, payload: [UInt8]),
    sourceLocation: SourceLocation = #_sourceLocation
) async throws {
    let frame = try #require(await stream.receiveFrame(), sourceLocation: sourceLocation)
    let (type, payload) = (frame.type, frame.payload)
    #expect(type == expected.type, sourceLocation: sourceLocation)
    #expect(payload == expected.payload, sourceLocation: sourceLocation)
}

private func message(_ value: String) -> (type: UInt64, payload: [UInt8]) {
    (FrameType.message.rawValue, encoded(value))
}

@Suite(.timeLimit(.minutes(1)))
struct PriorityUpdateTests {
    /// A server-streaming call with priority updates enabled, and its stream once the REQUEST and
    /// its message were read.
    private func heldCall() async throws -> (ServerStreamingCall<Text>, FakeStream, Channel) {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(
            serverStreamMethod, text("hi"), options: CallOptions(priority: background, priorityUpdates: true))
        let stream = await connection.accept()
        try await expectFrame(
            stream,
            (
                FrameType.request.rawValue,
                RpcRequest(method: serverStreamMethod.path, kind: .serverStreaming, priority: background.wire).encode()
            ))
        try await expectFrame(stream, message("hi"))
        return (call, stream, channel)
    }

    @Test func aServerStreamHoldsItsFINForUpdatesAndSendsItWhenTheResponseEnds() async throws {
        let (call, stream, channel) = try await heldCall()
        defer { channel.close() }
        #expect(!stream.clientFIN)
        stream.send(0, encoded("a"))
        #expect(try await call.receive() == text("a"))
        call.setPriority(urgent)
        try await expectFrame(stream, update(urgent))
        #expect(stream.priority == urgent)
        stream.send(3, status(), end: true)
        #expect(try await call.receive() == nil)
        #expect(await stream.receiveFrame() == nil)
        #expect(stream.clientFIN)
        #expect(stream.clientReset == nil)
        await stream.waitClosed()
    }

    @Test func aFailedStatusAlsoEndsTheHeldRequestWithFIN() async throws {
        let (call, stream, channel) = try await heldCall()
        defer { channel.close() }
        stream.send(3, status(5, "gone"), end: true)
        await #expect(throws: RPCError.self) { _ = try await call.receive() }
        #expect(await stream.receiveFrame() == nil)
        #expect(stream.clientFIN)
        #expect(stream.clientReset == nil)
    }

    @Test func withoutTheOptionAServerStreamEndsItsRequestsAndIgnoresChanges() async throws {
        let (channel, connection) = try makeChannel()
        defer { channel.close() }
        let call = channel.serverStream(serverStreamMethod, text("hi"), options: CallOptions(priority: background))
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        try await expectFrame(stream, message("hi"))
        #expect(await stream.receiveFrame() == nil)
        #expect(stream.clientFIN)
        call.setPriority(urgent)
        #expect(stream.priority == background)
        stream.send(3, status(), end: true)
        #expect(try await call.receive() == nil)
    }

    @Test func aBidiCallsUpdatesGoInOrderWithItsRequestsUntilItClosesThem() async throws {
        let (channel, connection) = try makeChannel()
        defer { channel.close() }
        let call = channel.bidiStream(bidiMethod, options: CallOptions(priority: background))
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        try await call.send(text("a"))
        call.setPriority(urgent)
        try await call.send(text("b"))
        try await expectFrame(stream, message("a"))
        try await expectFrame(stream, update(urgent))
        try await expectFrame(stream, message("b"))
        await call.closeSend()
        call.setPriority(background)
        #expect(await stream.receiveFrame() == nil)
        #expect(stream.priority == urgent)
        stream.send(3, status(), end: true)
        #expect(try await call.receive() == nil)
    }

    @Test func aChangeMadeAsTheRequestsCloseGoesOutAheadOfTheirEnd() async throws {
        let (channel, connection) = try makeChannel()
        defer { channel.close() }
        let call = channel.clientStream(clientStreamMethod)
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        stream.holdWrites()
        let sending = Task { try await call.send(text("a")) }
        try await eventually("the send is held") { stream.heldWriters == 1 }
        call.setPriority(urgent)
        let closing = Task { await call.core.closeSend() }
        try await eventually("the requests close") { call.core.priorityUpdatesClosed }
        stream.releaseWrites()
        try await sending.value
        await closing.value
        try await expectFrame(stream, message("a"))
        try await expectFrame(stream, update(urgent))
        #expect(await stream.receiveFrame() == nil)
        #expect(stream.clientFIN)
    }

    @Test func changesWhileTheStreamIsBlockedGoOutAsOneTheLatest() async throws {
        let (channel, connection) = try makeChannel()
        defer { channel.close() }
        let call = channel.bidiStream(bidiMethod)
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        stream.holdWrites()
        let sending = Task { try await call.send(text("a")) }
        try await eventually("the send is held") { stream.heldWriters == 1 }
        call.setPriority(Priority(urgency: 5))
        call.setPriority(background)
        call.setPriority(urgent)
        stream.releaseWrites()
        try await sending.value
        try await expectFrame(stream, message("a"))
        try await expectFrame(stream, update(urgent))
        await call.closeSend()
        #expect(await stream.receiveFrame() == nil)
        #expect(stream.priority == urgent)
    }

    @Test func aChangeBeforeTheRequestIsWrittenGoesRightAfterIt() async throws {
        let (channel, connection) = try makeChannel()
        defer { channel.close() }
        let call = channel.serverStream(
            serverStreamMethod, text("hi"), options: CallOptions(priority: background, priorityUpdates: true))
        call.setPriority(urgent)
        let stream = await connection.accept()
        // The REQUEST carries the call's first priority, and the update the change.
        try await expectFrame(
            stream,
            (
                FrameType.request.rawValue,
                RpcRequest(method: serverStreamMethod.path, kind: .serverStreaming, priority: background.wire).encode()
            ))
        try await expectFrame(stream, message("hi"))
        try await expectFrame(stream, update(urgent))
        #expect(stream.priority == urgent)
        stream.send(3, status(), end: true)
        #expect(try await call.receive() == nil)
    }

    @Test func aHeldRequestIsResetWhenAnUpdateIsStuckAsTheResponseEnds() async throws {
        let (call, stream, channel) = try await heldCall()
        defer { channel.close() }
        stream.holdWrites()
        call.setPriority(urgent)
        try await eventually("the update is held") { stream.heldWriters == 1 }
        stream.send(3, status(), end: true)
        #expect(try await call.receive() == nil)
        #expect(await stream.clientResetCode() == 1)
        stream.releaseWrites()
    }

    @Test func droppingTheCallAsItEndsStillEndsTheHeldRequestWithFIN() async throws {
        let (call, stream, channel) = try await heldCall()
        defer { channel.close() }
        stream.holdWrites()
        stream.send(3, status(), end: true)
        #expect(try await call.receive() == nil)
        try await eventually("the FIN is held") { stream.heldWriters == 1 }
        call.cancel()
        stream.releaseWrites()
        #expect(await stream.receiveFrame() == nil)
        #expect(stream.clientFIN)
        #expect(stream.clientReset == nil)
    }

    @Test func cancellingAHeldCallResetsItsRequest() async throws {
        let (call, stream, channel) = try await heldCall()
        defer { channel.close() }
        call.cancel()
        #expect(await stream.clientResetCode() == 1)
        #expect(!stream.clientFIN)
        call.setPriority(urgent)
        #expect(stream.priority == background)
    }
}
