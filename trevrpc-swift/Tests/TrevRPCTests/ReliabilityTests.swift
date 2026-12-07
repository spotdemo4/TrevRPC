// What calls and channels do when connections fail, close and reconnect, how far a call reads ahead,
// and the races between a call's steps.

import SwiftProtobuf
import Testing

@testable import TrevRPC

/// Waits until `condition` holds, failing the test after a few seconds.
func eventually(_ what: String, _ condition: () -> Bool) async throws {
    for _ in 0..<500 {
        if condition() { return }
        try await Task.sleep(for: .milliseconds(10))
    }
    Issue.record("\(what) never happened")
}

/// Answers one unary call on `connection` with `reply`.
func answer(_ connection: FakeConnection, _ reply: String) async {
    let stream = await connection.accept()
    stream.send(0, encoded(reply))
    stream.send(3, status(), end: true)
}

@Suite struct ConnectionFailureTests {
    @Test func aConnectionThatDropsMidCallFailsTheCallWithUnavailable() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(serverStreamMethod, text("s"))
        let stream = await connection.accept()
        stream.send(0, encoded("first"))
        #expect(try await call.receive() == text("first"))
        connection.drop("network gone")
        let error = try await #require(throws: RPCError.self) { try await call.receive() }
        #expect(error == RPCError(.unavailable, "network gone"))
        #expect(channel.transport == nil)
    }

    @Test func theChannelDialsAgainAfterItsConnectionCloses() async throws {
        let first = FakeConnection()
        let second = FakeConnection()
        let dialer = FakeDialer([first, second])
        let channel = try Channel(address: "localhost:1", dialer: dialer)
        async let one: Void = answer(first, "one")
        #expect(try await channel.unary(unaryMethod, text("x")) == text("one"))
        await one
        first.close()
        #expect(channel.transport == nil)
        async let two: Void = answer(second, "two")
        #expect(try await channel.unary(unaryMethod, text("x")) == text("two"))
        await two
        #expect(dialer.dials == 2)
    }

    @Test func aStreamThatCannotOpenLeavesAHealthyConnectionInUse() async throws {
        let connection = FakeConnection()
        let dialer = FakeDialer([connection])
        let channel = try Channel(address: "localhost:1", dialer: dialer)
        try await channel.connect()
        connection.refuseNextStream()
        let error = try await #require(throws: RPCError.self) { try await channel.unary(unaryMethod, text("x")) }
        #expect(error.code == .unavailable)
        async let reply: Void = answer(connection, "two")
        #expect(try await channel.unary(unaryMethod, text("x")) == text("two"))
        await reply
        #expect(dialer.dials == 1)
    }

    @Test func closingTheChannelFailsItsCallsInFlightAndLaterOnes() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.bidiStream(bidiMethod)
        try await call.send(text("1"))
        _ = await connection.accept()
        channel.close()
        let error = try await #require(throws: RPCError.self) { try await call.receive() }
        #expect(error.code == .unavailable)
        let later = try await #require(throws: RPCError.self) { try await channel.unary(unaryMethod, text("x")) }
        #expect(later == RPCError(.cancelled, "channel closed"))
    }

    @Test func aDialThatOutlastsTheConnectTimeoutIsUnavailable() async throws {
        let channel = try Channel(
            address: "localhost:1", dialer: FakeDialer([]), options: ChannelOptions(connectTimeout: .milliseconds(50)))
        let error = try await #require(throws: RPCError.self) { try await channel.connect() }
        #expect(error.code == .unavailable)
        #expect(error.message.hasPrefix("transport unavailable: no connection to localhost:1 within"))
    }
}

@Suite struct ReadAheadTests {
    @Test func aCallReadsAtMost32MessagesAheadOfItsCaller() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(serverStreamMethod, text("s"))
        let stream = await connection.accept()
        var burst: [UInt8] = []
        for index in 0..<40 {
            appendFrame(.message, encoded("m\(index)"), to: &burst)
        }
        stream.sendRaw(burst)
        try await eventually("the burst was read") { stream.unread == 0 }
        // The queue is full, so the call stops reading: a later message stays with the server,
        // holding it back through flow control.
        try await eventually("reading paused") { call.core.isWaitingForRoom }
        #expect(call.core.queuedMessages == 32)
        stream.send(0, encoded("late"))
        #expect(stream.unread > 0)
        for index in 0..<10 {
            #expect(try await call.receive() == text("m\(index)"))
        }
        try await eventually("reading resumed") { stream.unread == 0 }
        stream.send(3, status(), end: true)
        var rest: [String] = []
        while let message = try await call.receive() {
            rest.append(message.value)
        }
        #expect(rest == (10..<40).map { "m\($0)" } + ["late"])
    }

    @Test func aCallReadsAtMostAMebibyteAheadOfItsCaller() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(serverStreamMethod, text("s"))
        let stream = await connection.accept()
        let large = String(repeating: "x", count: 600 * 1024)
        // Two take 1.2 MiB, so the third waits for room, and the call stops reading behind it.
        for _ in 0..<3 {
            stream.send(0, encoded(large))
        }
        try await eventually("reading paused") { call.core.isWaitingForRoom }
        #expect(call.core.queuedMessages == 2)
        stream.send(0, encoded("late"))
        #expect(stream.unread > 0)
        #expect(try await call.receive() == text(large))
        try await eventually("reading resumed") { stream.unread == 0 }
        stream.send(3, status(), end: true)
        #expect(try await call.receive() == text(large))
        #expect(try await call.receive() == text(large))
        #expect(try await call.receive() == text("late"))
        #expect(try await call.receive() == nil)
    }
}

@Suite struct RaceTests {
    @Test func failingACallThatHasItsOutcomeKeepsItsQueuedMessages() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(serverStreamMethod, text("s"))
        let stream = await connection.accept()
        stream.send(0, encoded("a"))
        stream.send(0, encoded("b"))
        stream.send(3, status(), end: true)
        _ = try await call.status()
        // As a deadline that fires as STATUS arrives, or a write that fails after it, would.
        call.core.fail(RPCError(.deadlineExceeded, "deadline exceeded"))
        #expect(try await call.receive() == text("a"))
        #expect(try await call.receive() == text("b"))
        #expect(try await call.receive() == nil)
    }

    @Test func aSendTheServerStoppedReportsItsStatusThoughAMessageArrivesFirst() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.bidiStream(bidiMethod)
        try await call.send(text("1"))
        let stream = await connection.accept()
        stream.stop(0)
        let server = Task {
            // Once the client's send found the stream stopped and waits for the outcome, a message
            // wakes it, and it must wait again for the STATUS behind it.
            try await eventually("the send was refused") { stream.refusedWrites == 1 }
            try await eventually("the send waits") { call.core.waiterCount == 1 }
            stream.send(0, encoded("echo"))
            try await eventually("the echo was queued") { call.core.queuedMessages == 1 }
            try await eventually("the send waits again") { call.core.waiterCount == 1 }
            stream.send(3, status(10, "abort"), end: true)
        }
        let error = try await #require(throws: RPCError.self) { try await call.send(text("2")) }
        #expect(error.code == .aborted && error.message == "abort")
        try await server.value
    }

    @Test(.timeLimit(.minutes(1)))
    func aSendTheServerStoppedReturnsWhenReadingPausesBehindUnreceivedMessages() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.bidiStream(bidiMethod)
        try await call.send(text("1"))
        let stream = await connection.accept()
        stream.stop(0)
        let server = Task {
            try await eventually("the send waits") { stream.refusedWrites == 1 && call.core.waiterCount == 1 }
            // A full queue, behind which the send waits again; then the message that finds no room.
            var burst: [UInt8] = []
            for index in 0..<32 {
                appendFrame(.message, encoded("m\(index)"), to: &burst)
            }
            stream.sendRaw(burst)
            try await eventually("the queue is full") { call.core.queuedMessages == 32 }
            try await eventually("the send waits again") { call.core.waiterCount == 1 }
            stream.send(0, encoded("m32"))
            stream.send(3, status(10, "abort"), end: true)
        }
        // Its caller receives only after the send returns, so the send must not wait for a STATUS
        // queued behind messages nobody receives.
        let error = try await #require(throws: RPCError.self) { try await call.send(text("2")) }
        #expect(error.code == .cancelled)
        try await server.value
        var received = 0
        do {
            while try await call.receive() != nil { received += 1 }
        } catch {
            #expect(error.code == .aborted)
        }
        #expect(received == 33)
    }

    @Test func closingTheRequestsDuringASendEndsThemAfterIt() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.clientStream(clientStreamMethod)
        try await call.send(text("a"))
        let stream = await connection.accept()
        stream.holdWrites()
        let sending = Task { try await call.send(text("b")) }
        try await eventually("the send is held") { stream.heldWriters == 1 }
        let closing = Task { try await call.closeAndReceive() }
        // The read side's pump waits on the stream, so the call's one waiter is closeSend.
        try await eventually("closeSend waits for the send") { call.core.waiterCount == 1 }
        #expect(!stream.clientFIN)
        stream.releaseWrites()
        try await sending.value
        var received: [String] = []
        _ = await stream.receiveFrame()
        while let frame = await stream.receiveFrame() {
            received.append(try Text(serializedBytes: frame.payload).value)
        }
        #expect(received == ["a", "b"])
        #expect(stream.clientFIN)
        stream.send(0, encoded("ab"))
        stream.send(3, status(), end: true)
        #expect(try await closing.value == text("ab"))
    }
}
