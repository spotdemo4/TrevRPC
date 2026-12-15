// Calls against a scripted server: the frames they write, how they read the response grammar, and
// the protocol's cancel semantics.

import SwiftProtobuf
import Synchronization
import Testing

@testable import TrevRPC

typealias Text = Google_Protobuf_StringValue

let unaryMethod = MethodDescriptor<Text, Text>(path: "/test.Echo/Unary", kind: .unary)
let serverStreamMethod = MethodDescriptor<Text, Text>(path: "/test.Echo/ServerStream", kind: .serverStreaming)
let clientStreamMethod = MethodDescriptor<Text, Text>(path: "/test.Echo/ClientStream", kind: .clientStreaming)
let bidiMethod = MethodDescriptor<Text, Text>(path: "/test.Echo/Bidi", kind: .bidiStreaming)

func text(_ value: String) -> Text {
    Text(value)
}

func encoded(_ value: String) -> [UInt8] {
    try! Text(value).serializedBytes()
}

func status(_ code: UInt32 = 0, _ message: String = "", metadata: Metadata = [:], details: [StatusDetail] = [])
    -> [UInt8]
{
    var out = ProtoWriter()
    out.varintField(1, UInt64(code))
    out.stringField(2, message)
    out.mapField(3, metadata)
    for detail in details {
        var entry = ProtoWriter()
        entry.stringField(1, detail.type)
        entry.lengthField(2, detail.value)
        out.lengthField(5, entry.bytes)
    }
    return out.bytes
}

func headersPayload(_ metadata: Metadata) -> [UInt8] {
    var out = ProtoWriter()
    out.mapField(1, metadata)
    return out.bytes
}

func makeChannel(_ options: ChannelOptions = ChannelOptions()) throws -> (Channel, FakeConnection) {
    let connection = FakeConnection()
    let channel = try Channel(address: "localhost:1", dialer: FakeDialer(connection: connection), options: options)
    return (channel, connection)
}

/// Collects what callbacks report.
final class Box<Value: Sendable>: Sendable {
    private let values = Mutex<[Value]>([])
    var all: [Value] { values.withLock { $0 } }
    func append(_ value: Value) { values.withLock { $0.append(value) } }
}

@Suite struct UnaryTests {
    @Test func writesTheRequestAndItsMessageWithTheEndAndReadsTheResponse() async throws {
        let (channel, connection) = try makeChannel()
        let headers = Box<Metadata>()
        let trailers = Box<Metadata>()
        let response = Task {
            try await channel.unary(
                unaryMethod, text("hi"),
                options: CallOptions(
                    metadata: ["X-Key": Array("v".utf8)],
                    onResponseHeaders: { headers.append($0) },
                    onResponseMetadata: { trailers.append($0) }))
        }
        let stream = await connection.accept()
        let request = try #require(await stream.receiveFrame())
        #expect(request.type == FrameType.request.rawValue)
        #expect(
            request.payload == RpcRequest(method: "/test.Echo/Unary", metadata: ["x-key": Array("v".utf8)]).encode())
        let message = try #require(await stream.receiveFrame())
        #expect(message.type == 0 && message.payload == encoded("hi"))
        #expect(await stream.receiveFrame() == nil)
        #expect(stream.clientFIN)
        stream.send(2, headersPayload(["h": Array("1".utf8)]))
        stream.send(0, encoded("hi!"))
        stream.send(3, status(metadata: ["t": Array("2".utf8)]), end: true)
        #expect(try await response.value == text("hi!"))
        #expect(headers.all == [["h": Array("1".utf8)]])
        #expect(trailers.all == [["t": Array("2".utf8)]])
        await stream.waitClosed()
        #expect(stream.clientReset == nil)
    }

    @Test func reportsTheStatusItsDetailsAndTheRetryDelay() async throws {
        let (channel, connection) = try makeChannel()
        let response = Task { try await channel.unary(unaryMethod, text("hi")) }
        let stream = await connection.accept()
        // google.rpc.RetryInfo{retry_delay: {seconds: 1, nanos: 500000000}}
        let retry = StatusDetail(type: "google.rpc.RetryInfo", value: hex("0a0808011080cab5ee01"))
        stream.send(3, status(8, "slow down", metadata: ["t": Array("x".utf8)], details: [retry]), end: true)
        let error = try await #require(throws: RPCError.self) { try await response.value }
        #expect(error.code == .resourceExhausted && error.message == "slow down")
        #expect(error.metadata == ["t": Array("x".utf8)])
        #expect(error.retryDelay == .milliseconds(1500))
    }

    @Test func aServerThatStopsTheRequestReportsItsStatus() async throws {
        let (channel, connection) = try makeChannel()
        let stream0 = Task { await connection.accept() }
        let call = Task { try await channel.unary(unaryMethod, text("hi")) }
        let stream = await stream0.value
        stream.send(3, status(5, "missing"), end: true)
        let error = try await #require(throws: RPCError.self) { try await call.value }
        #expect(error.code == .notFound)
    }

    @Test func endingBeforeStatusIsInternal() async throws {
        let (channel, connection) = try makeChannel()
        let response = Task { try await channel.unary(unaryMethod, text("hi")) }
        let stream = await connection.accept()
        stream.send(0, encoded("hi"), end: true)
        let error = try await #require(throws: RPCError.self) { try await response.value }
        #expect(error == RPCError(.internal, "response stream ended before STATUS"))
    }

    @Test func aTruncatedFrameIsInternal() async throws {
        let (channel, connection) = try makeChannel()
        let response = Task { try await channel.unary(unaryMethod, text("hi")) }
        let stream = await connection.accept()
        stream.sendRaw([0x00, 0x05, 0x01], end: true)
        let error = try await #require(throws: RPCError.self) { try await response.value }
        #expect(error == RPCError(.internal, "stream ended in the middle of a frame"))
    }

    @Test func okWithoutAMessageIsInternal() async throws {
        let (channel, connection) = try makeChannel()
        let response = Task { try await channel.unary(unaryMethod, text("hi")) }
        let stream = await connection.accept()
        stream.send(3, status(), end: true)
        let error = try await #require(throws: RPCError.self) { try await response.value }
        #expect(error == RPCError(.internal, "OK status without a response message"))
    }

    @Test func aFrameAfterStatusAbortsTheStreamButKeepsTheOutcome() async throws {
        let (channel, connection) = try makeChannel()
        let response = Task { try await channel.unary(unaryMethod, text("hi")) }
        let stream = await connection.accept()
        stream.send(0, encoded("ok"))
        stream.send(3, status())
        stream.send(0, encoded("late"), end: true)
        #expect(try await response.value == text("ok"))
        #expect(await stream.clientStopCode() == 1)
    }

    @Test func aResetIsCancelled() async throws {
        let (channel, connection) = try makeChannel()
        let response = Task { try await channel.unary(unaryMethod, text("hi")) }
        let stream = await connection.accept()
        stream.reset(2)
        let error = try await #require(throws: RPCError.self) { try await response.value }
        #expect(error.code == .cancelled)
    }

    @Test func theRequestCarriesTheTimeout() async throws {
        let (channel, connection) = try makeChannel()
        let response = Task {
            try await channel.unary(unaryMethod, text("hi"), options: CallOptions(timeout: .seconds(60)))
        }
        let stream = await connection.accept()
        let request = try #require(await stream.receiveFrame())
        var reader = ProtoReader(request.payload)
        var timeout: UInt64 = 0
        while let field = try reader.next() {
            if field.number == 4 { timeout = try field.value.integer() }
        }
        #expect(timeout == 60_000_000_000)
        response.cancel()
        _ = try? await response.value
    }

    @Test func theDeadlineResetsAndStopsTheStream() async throws {
        let (channel, connection) = try makeChannel()
        // The deadline runs on the real clock from the call's start, so it outlasts the time the
        // call takes to open its stream and write its request on a loaded machine; a deadline that
        // passed first would leave no stream to accept.
        let response = Task {
            try await channel.unary(unaryMethod, text("hi"), options: CallOptions(timeout: .seconds(2)))
        }
        let stream = await connection.accept()
        _ = try #require(await stream.receiveFrame())
        let error = try await #require(throws: RPCError.self) { try await response.value }
        #expect(error == RPCError(.deadlineExceeded, "deadline exceeded"))
        #expect(await stream.clientStopCode() == 1)
    }

    @Test func cancellingTheTaskCancelsTheCall() async throws {
        let (channel, connection) = try makeChannel()
        let call = Task { try await channel.unary(unaryMethod, text("hi")) }
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        call.cancel()
        let error = try await #require(throws: RPCError.self) { try await call.value }
        #expect(error.code == .cancelled)
        #expect(await stream.clientStopCode() == 1)
    }

    @Test func aTaskCancelledOnceTheCallFinishedStillGetsTheResponse() async throws {
        let (channel, connection) = try makeChannel()
        // The call `unary` makes, so that the test can wait for its outcome before the task that
        // takes the response is cancelled.
        let core = CallCore(
            channel: channel, path: unaryMethod.path, traits: CompressionTraits(unaryMethod), options: CallOptions(),
            defaultPriority: unaryMethod.priority, first: encoded("hi"))
        let stream = await connection.accept()
        stream.send(0, encoded("hello"))
        stream.send(3, status(), end: true)
        _ = try await core.status()
        let cancelled = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await core.response()
        }
        #expect(try await cancelled.value == encoded("hello"))
    }

    @Test func invalidMetadataFailsBeforeAnythingIsSent() async throws {
        let (channel, _) = try makeChannel()
        let error = try await #require(throws: RPCError.self) {
            try await channel.unary(unaryMethod, text("hi"), options: CallOptions(metadata: ["trevrpc-x": []]))
        }
        #expect(error.code == .invalidArgument)
    }
}

@Suite struct StreamingTests {
    @Test func serverStreamingDeliversEveryMessageThenEnds() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(serverStreamMethod, text("s"))
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        _ = await stream.receiveFrame()
        stream.send(2, headersPayload(["h": Array("1".utf8)]))
        for index in 0..<3 {
            stream.send(0, encoded("s\(index)"))
        }
        stream.send(3, status(), end: true)
        #expect(try await call.headers() == ["h": Array("1".utf8)])
        var received: [String] = []
        for try await message in call {
            received.append(message.value)
        }
        #expect(received == ["s0", "s1", "s2"])
        #expect(try await call.status() == Status())
    }

    @Test func serverStreamingReportsAFailureAfterItsMessages() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(serverStreamMethod, text("s"))
        let stream = await connection.accept()
        stream.send(0, encoded("a"))
        stream.send(3, status(9, "stop"), end: true)
        #expect(try await call.receive() == text("a"))
        let error = try await #require(throws: RPCError.self) { try await call.receive() }
        #expect(error.code == .failedPrecondition && error.message == "stop")
    }

    @Test func aCancelledTaskGetsNoQueuedResponseAndCancelsTheCall() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(serverStreamMethod, text("s"))
        let stream = await connection.accept()
        for index in 0..<3 {
            stream.send(0, encoded("m\(index)"))
        }
        await call.core.wait { $0.queuedCount == 3 }
        let received = Box<String>()
        let loop = Task {
            for try await message in call {
                received.append(message.value)
                withUnsafeCurrentTask { $0?.cancel() }
            }
        }
        let error = try await #require(throws: RPCError.self) { try await loop.value }
        #expect(error.code == .cancelled)
        #expect(received.all == ["m0"])
        #expect(await stream.clientStopCode() == 1)
        // The call is cancelled, so its queued responses are gone for every task.
        let later = try await #require(throws: RPCError.self) { try await call.receive() }
        #expect(later.code == .cancelled)
    }

    @Test func aFinishedCallKeepsItsQueuedResponsesFromACancelledTask() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(serverStreamMethod, text("s"))
        let stream = await connection.accept()
        stream.send(0, encoded("a"))
        stream.send(0, encoded("b"))
        stream.send(3, status(), end: true)
        _ = try await call.status()
        let cancelled = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await call.receive()
        }
        let error = try await #require(throws: RPCError.self) { try await cancelled.value }
        #expect(error.code == .cancelled)
        #expect(try await call.receive() == text("a"))
        #expect(try await call.receive() == text("b"))
        #expect(try await call.receive() == nil)
        #expect(try await call.status() == Status())
    }

    @Test func aCancelledTaskGetsTheFailureOfAFailedCall() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(serverStreamMethod, text("s"))
        let stream = await connection.accept()
        stream.send(0, encoded("a"))
        stream.send(3, status(9, "stop"), end: true)
        await call.core.wait { $0.end != nil }
        let cancelled = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await call.receive()
        }
        let error = try await #require(throws: RPCError.self) { try await cancelled.value }
        #expect(error.code == .failedPrecondition && error.message == "stop")
        #expect(try await call.receive() == text("a"))
    }

    @Test func clientStreamingSendsThenEndsThenReceives() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.clientStream(clientStreamMethod)
        let server = Task { () -> [String] in
            let stream = await connection.accept()
            _ = await stream.receiveFrame()
            var received: [String] = []
            while let frame = await stream.receiveFrame() {
                received.append(try! Text(serializedBytes: frame.payload).value)
            }
            stream.send(0, encoded(received.joined()))
            stream.send(3, status(), end: true)
            return received
        }
        for message in ["a", "b", "c"] {
            try await call.send(text(message))
        }
        #expect(try await call.closeAndReceive() == text("abc"))
        #expect(await server.value == ["a", "b", "c"])
    }

    @Test func closeAndReceiveInATaskCancelledOnceTheCallFinishedReturnsTheResponse() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.clientStream(clientStreamMethod)
        try await call.send(text("a"))
        let stream = await connection.accept()
        stream.send(0, encoded("done"))
        stream.send(3, status(), end: true)
        _ = try await call.status()
        let cancelled = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await call.closeAndReceive()
        }
        #expect(try await cancelled.value == text("done"))
    }

    @Test func aSendAfterTheServerStoppedTheRequestsThrowsTheStatus() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.bidiStream(bidiMethod)
        try await call.send(text("1"))
        let stream = await connection.accept()
        stream.send(3, status(10, "abort"), end: true)
        stream.stop(0)
        let error = try await #require(throws: RPCError.self) { try await call.send(text("2")) }
        #expect(error.code == .aborted && error.message == "abort")
    }

    @Test func aStatusWhileUploadingResetsTheUpload() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.bidiStream(bidiMethod)
        try await call.send(text("1"))
        let stream = await connection.accept()
        stream.send(3, status(), end: true)
        #expect(try await call.receive() == nil)
        #expect(await stream.clientResetCode() == 1)
    }

    @Test func droppingACallCancelsIt() async throws {
        let (channel, connection) = try makeChannel()
        var call: BidiStreamingCall<Text, Text>? = channel.bidiStream(bidiMethod)
        try await call?.send(text("1"))
        let stream = await connection.accept()
        call = nil
        #expect(await stream.clientResetCode() == 1)
        #expect(await stream.clientStopCode() == 1)
    }

    @Test func aSecondResponseOnAUnaryShapedCallIsInternal() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.clientStream(clientStreamMethod)
        let stream = await connection.accept()
        stream.send(0, encoded("a"))
        stream.send(0, encoded("b"))
        let error = try await #require(throws: RPCError.self) { try await call.closeAndReceive() }
        #expect(error == RPCError(.internal, "more than one response message"))
    }
}

@Suite struct ConnectionMetadataTests {
    struct Offered: Equatable {
        var id: UInt32
        var metadata: Metadata
    }

    func connectionMetadata(_ payload: [UInt8]) throws -> Offered? {
        var reader = ProtoReader(payload)
        while let field = try reader.next() {
            guard field.number == 9 else { continue }
            var inner = ProtoReader(try field.value.bytes())
            var id: UInt32 = 0
            var metadata: Metadata = [:]
            while let entry = try inner.next() {
                if entry.number == 1 { id = try entry.value.uint32() }
                if entry.number == 2 { try entry.value.mapEntry(into: &metadata) }
            }
            return Offered(id: id, metadata: metadata)
        }
        return nil
    }

    func answer(_ id: UInt32) -> [UInt8] {
        var out = ProtoWriter()
        out.varintField(3, UInt64(id))
        return out.bytes
    }

    @Test func offersUntilConfirmedThenRefersAndOffersAReplacementAgain() async throws {
        let (channel, connection) = try makeChannel(ChannelOptions(connectionMetadata: ["k": Array("1".utf8)]))
        func call(answering id: UInt32?) async throws -> Offered? {
            let response = Task { try await channel.unary(unaryMethod, text("x")) }
            let stream = await connection.accept()
            let request = try #require(await stream.receiveFrame())
            if let id { stream.send(6, answer(id)) }
            stream.send(0, encoded("x"))
            stream.send(3, status(), end: true)
            _ = try await response.value
            return try connectionMetadata(request.payload)
        }
        #expect(try await call(answering: nil) == Offered(id: 1, metadata: ["k": Array("1".utf8)]))
        #expect(try await call(answering: 1) == Offered(id: 1, metadata: ["k": Array("1".utf8)]))
        #expect(try await call(answering: nil) == Offered(id: 1, metadata: [:]))
        try channel.setConnectionMetadata(["k": Array("2".utf8)])
        #expect(try await call(answering: nil) == Offered(id: 2, metadata: ["k": Array("2".utf8)]))
        try channel.setConnectionMetadata([:])
        #expect(try await call(answering: nil) == nil)
    }
}

@Suite struct ValidationTests {
    @Test func metadataKeysAreLowercasedAndChecked() throws {
        #expect(try normalizeMetadata(["A-B": [1]]) == ["a-b": [1]])
        #expect(throws: RPCError.self) { try normalizeMetadata(["": []]) }
        #expect(throws: RPCError.self) { try normalizeMetadata(["a b": []]) }
        #expect(throws: RPCError.self) { try normalizeMetadata(["trevrpc-x": []]) }
        #expect(throws: RPCError.self) { try normalizeMetadata(["k": [UInt8](repeating: 0, count: 8193)]) }
    }

    @Test func addressesAreHostAndPort() throws {
        #expect(try parseAddress("localhost:443") == ("localhost", 443))
        #expect(try parseAddress("[::1]:443") == ("::1", 443))
        #expect(throws: RPCError.self) { try parseAddress("::1:443") }
        #expect(throws: RPCError.self) { try parseAddress("localhost") }
        #expect(throws: RPCError.self) { try parseAddress("localhost:0") }
    }

    @Test func retryDelaysThatAreNotValidDurationsAreIgnored() {
        #expect(RPCError.retryDelay(hex("0a0808011080cab5ee01")) == .milliseconds(1500))
        #expect(RPCError.retryDelay(hex("0a020801")) == .seconds(1))
        // Negative seconds.
        #expect(RPCError.retryDelay(hex("0a0b08ffffffffffffffffff01")) == nil)
        // Not a message.
        #expect(RPCError.retryDelay(hex("0a")) == nil)
    }
}
