// Message arrival timing: how frames are resolved against the stamps of the reads that brought them,
// and what calls that opt in, and calls that do not, get on their stream, in datagrams and on
// message streams.

import SwiftProtobuf
import Synchronization
import Testing

@testable import TrevRPC

private let t0 = ContinuousClock.now
private func at(_ milliseconds: Int) -> ContinuousClock.Instant { t0 + .milliseconds(milliseconds) }

private func timing(_ first: Int, _ last: Int, wireSize: Int, laterBytes: Int) -> MessageTiming {
    MessageTiming(firstByteAt: at(first), lastByteAt: at(last), wireSize: wireSize, laterBytes: laterBytes)
}

private let timed = CallOptions(messageTiming: true)

@Suite struct ArrivalLogTests {
    @Test func aFrameInOneReadHasNoLaterBytes() {
        var log = ArrivalLog()
        log.add(10, at: at(1))
        let resolved = log.frame(2..<8)
        #expect(resolved == timing(1, 1, wireSize: 6, laterBytes: 0))
    }

    @Test func aFrameOverSeveralReadsCountsTheBytesAfterItsFirstRead() {
        var log = ArrivalLog()
        log.add(4, at: at(1))
        log.add(3, at: at(2))
        log.add(5, at: at(3))
        log.add(5, at: at(4))
        // Starts in the first read, ends in the third: the bytes of the second and third count.
        let first = log.frame(2..<10)
        #expect(first == timing(1, 3, wireSize: 8, laterBytes: 6))
        // Starts where the third read did, and ends with the last read.
        let second = log.frame(10..<17)
        #expect(second == timing(3, 4, wireSize: 7, laterBytes: 5))
    }

    @Test func readsOfTheSameTimeAreOne() {
        var log = ArrivalLog()
        log.add(2, at: at(1))
        log.add(3, at: at(1))
        log.add(0, at: at(2))
        log.add(4, at: at(3))
        let resolved = log.frame(0..<9)
        #expect(resolved == timing(1, 3, wireSize: 9, laterBytes: 4))
        #expect(log.received == 9)
    }

    @Test func aFrameTheReadsDoNotCoverHasNoTiming() {
        var log = ArrivalLog()
        log.add(4, at: at(1))
        #expect(log.frame(2..<6) == nil)
        #expect(log.frame(4..<4) == nil)
    }

    @Test func framesResolvedInOrderForgetTheReadsBehindThem() {
        var log = ArrivalLog()
        for index in 0..<200 {
            log.add(10, at: at(index))
        }
        for index in 0..<199 {
            let resolved = log.frame(index * 10 + 5..<index * 10 + 15)
            #expect(resolved == timing(index, index + 1, wireSize: 10, laterBytes: 5))
        }
    }
}

@Suite struct FrameOffsetTests {
    @Test func discardingForgetsTheReadsBeforeAnOffsetAndKeepsTheRest() {
        var log = ArrivalLog()
        for index in 0..<100 {
            log.add(3, at: at(index))
        }
        #expect(log.count == 100)
        // The read ending at 150 goes; the one from 150 to 153 may still hold a frame.
        log.discard(upTo: 150)
        #expect(log.count == 50)
        let resolved = log.frame(150..<153)
        #expect(resolved == timing(50, 50, wireSize: 3, laterBytes: 0))
        log.discard(upTo: 300)
        #expect(log.count == 0)
    }

    @Test func theFrameReaderReportsTheStreamOffsetsOfItsLastFrame() throws {
        var reader = FrameReader()
        var bytes: [UInt8] = []
        appendFrame(.headers, [1, 2, 3], to: &bytes)
        // An unknown frame, skipped, then a message with a non-minimal two-byte length.
        bytes += [0x21, 1, 9]
        bytes += [0x00, 0x40, 2, 7, 7]
        reader.feed(bytes[..<6])
        #expect(try reader.next()?.type == .headers)
        #expect(reader.lastFrame == 0..<5)
        #expect(try reader.next() == nil)
        reader.feed(bytes[6...])
        let message = try #require(try reader.next())
        #expect(message.payload == [7, 7])
        #expect(reader.lastFrame == 8..<13)
        // Past the buffer's compaction, offsets go on counting from the stream's start.
        for _ in 0..<3 {
            reader.feed(messageFrame("x"))
            _ = try reader.next()
        }
        let size = messageFrame("x").count
        #expect(reader.lastFrame == 13 + 2 * size..<13 + 3 * size)
    }

    @Test func theMessageStreamReaderReportsWhereItsMessageFrameIs() {
        var reader = MessageStreamReader()
        var bytes: [UInt8] = []
        Varint.append(messageStreamType, to: &bytes)
        Varint.append(300, to: &bytes)
        bytes += [0x21, 1, 9]
        let frame = messageFrame("hello")
        bytes += frame
        let prefix = bytes.count - frame.count
        #expect(reader.feed(Array(bytes[..<2])) == nil)
        reader.maxFrameSize = 1024
        #expect(reader.feed(Array(bytes[2..<(prefix + 1)])) == nil)
        #expect(reader.feed(Array(bytes[(prefix + 1)...])) == nil)
        #expect(reader.finish() == .received(Frame(type: .message, payload: encoded("hello"))))
        #expect(reader.messageSpan == prefix..<bytes.count)
    }

    @Test func aDatagramsFramesComeWithTheirSizeOnTheWire() throws {
        var datagram = encodeDatagram(flow: 7, frame: messageFrame("a"))
        // A message with a non-minimal two-byte length.
        datagram += [0x00, 0x40, 1, 9]
        let (_, start) = try #require(datagramFlow(datagram))
        let sizes = datagramFrames(datagram, from: start)?.map { $0.wireSize }
        #expect(sizes == [messageFrame("a").count, 4])
    }
}

@Suite struct FakeStreamTimingTests {
    @Test func aTimedReadReturnsTheStampsTheServerScripted() async throws {
        let stream = FakeStream()
        stream.recordArrivals()
        stream.sendRaw([1, 2], at: at(1))
        stream.sendRaw([3], at: at(2))
        stream.sendRaw([], end: true, at: at(3))
        let read = try await stream.readTimed()
        #expect(
            read
                == TimedBytes(
                    bytes: [1, 2, 3], reads: [ArrivedRead(size: 2, at: at(1)), ArrivedRead(size: 1, at: at(2))]))
        #expect(try await stream.readTimed() == nil)
        #expect(stream.recordsArrivals && stream.timedReads == 2)
    }
}

@Suite struct CallTimingTests {
    @Test func aTimedCallGetsWhenEachMessageOnItsStreamArrived() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(serverStreamMethod, text("go"), options: timed)
        let stream = await connection.accept()
        #expect(await stream.receiveFrame()?.type == FrameType.request.rawValue)
        #expect(stream.recordsArrivals)
        var headers: [UInt8] = []
        appendFrame(.headers, [], to: &headers)
        let first = messageFrame("the first message")
        // The first message starts in the read that brings the HEADERS and ends in the next one.
        stream.sendRaw(headers + first[..<3], at: at(1))
        stream.sendRaw(Array(first[3...]), at: at(2))
        let second = messageFrame("second")
        stream.sendRaw(second, at: at(3))
        stream.send(FrameType.status.rawValue, status(), end: true, at: at(4))

        let one = try #require(try await call.receiveTimed())
        #expect(one.message.value == "the first message")
        #expect(one.timing == timing(1, 2, wireSize: first.count, laterBytes: first.count - 3))
        let two = try #require(try await call.receiveTimed())
        #expect(two.message.value == "second")
        #expect(two.timing == timing(3, 3, wireSize: second.count, laterBytes: 0))
        #expect(try await call.receiveTimed() == nil)
    }

    @Test func aCallWithoutTheOptionNeitherStampsNorReturnsTimings() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(serverStreamMethod, text("go"))
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        stream.send(FrameType.message.rawValue, encoded("plain"))
        stream.send(FrameType.status.rawValue, status(), end: true)
        let one = try #require(try await call.receiveTimed())
        #expect(one.message.value == "plain" && one.timing == nil)
        #expect(try await call.receiveTimed() == nil)
        // The transport was never asked to stamp, or to read with stamps.
        #expect(!stream.recordsArrivals && stream.timedReads == 0)
    }

    @Test func unaryAndClientStreamingCallsIgnoreTheOption() async throws {
        let (channel, connection) = try makeChannel()
        let reply = Task { try await channel.unary(unaryMethod, text("hi"), options: timed) }
        let unary = await connection.accept()
        _ = await unary.receiveFrame()
        unary.send(FrameType.message.rawValue, encoded("ok"))
        unary.send(FrameType.status.rawValue, status(), end: true)
        #expect(try await reply.value.value == "ok")
        #expect(!unary.recordsArrivals && unary.timedReads == 0)

        let upload = channel.clientStream(clientStreamMethod, options: timed)
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        stream.send(FrameType.message.rawValue, encoded("done"))
        stream.send(FrameType.status.rawValue, status(), end: true)
        #expect(try await upload.closeAndReceive().value == "done")
        #expect(!stream.recordsArrivals && stream.timedReads == 0)
    }

    @Test func aBidirectionalCallsTimedResponsesIterate() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.bidiStream(bidiMethod, options: timed)
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        await call.closeSend()
        stream.sendRaw(messageFrame("a"), at: at(1))
        stream.sendRaw(messageFrame("b"), at: at(2))
        stream.send(FrameType.status.rawValue, status(), end: true)
        var received: [(String, MessageTiming?)] = []
        for try await (message, timing) in call.timed() {
            received.append((message.value, timing))
        }
        let size = messageFrame("a").count
        #expect(received.map { $0.0 } == ["a", "b"])
        #expect(
            received.map { $0.1 } == [
                timing(1, 1, wireSize: size, laterBytes: 0), timing(2, 2, wireSize: size, laterBytes: 0),
            ])
    }

    @Test func timingsStayWithTheirMessagesAsTheQueueMovesOn() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(serverStreamMethod, text("go"), options: timed)
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        let count = 300
        let sender = Task {
            for index in 0..<count {
                stream.sendRaw(messageFrame("\(index)"), at: at(index))
            }
            stream.send(FrameType.status.rawValue, status(), end: true)
        }
        for index in 0..<count {
            let next = try #require(try await call.receiveTimed())
            #expect(next.message.value == "\(index)")
            #expect(next.timing?.firstByteAt == at(index))
            #expect(next.timing?.wireSize == messageFrame("\(index)").count)
        }
        #expect(try await call.receiveTimed() == nil)
        await sender.value
    }

    @Test func datagramMessagesArriveAtOnceWhetherHeldOrNot() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.serverStream(unreliableResponsesMethod, text("go"), options: timed)
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        // Held until the HEADERS.
        let before = ContinuousClock.now
        flows.sendToClient(encodeDatagram(flow: 1, frame: messageFrame("held")))
        let between = ContinuousClock.now
        stream.send(FrameType.headers.rawValue)
        stream.sendRaw(messageFrame("on the stream"), at: at(1))
        let held = try #require(try await call.receiveTimed())
        #expect(held.message.value == "held")
        let heldTiming = try #require(held.timing)
        #expect(heldTiming.firstByteAt == heldTiming.lastByteAt)
        #expect(heldTiming.firstByteAt >= before && heldTiming.firstByteAt <= between)
        #expect(heldTiming.wireSize == messageFrame("held").count && heldTiming.laterBytes == 0)
        let onStream = try #require(try await call.receiveTimed())
        #expect(onStream.timing == timing(1, 1, wireSize: messageFrame("on the stream").count, laterBytes: 0))
        // Delivered as it arrives.
        let sent = ContinuousClock.now
        flows.sendToClient(encodeDatagram(flow: 1, frame: messageFrame("later")))
        let later = try #require(try await call.receiveTimed())
        #expect(later.message.value == "later")
        let laterTiming = try #require(later.timing)
        #expect(laterTiming.firstByteAt >= sent && laterTiming.firstByteAt == laterTiming.lastByteAt)
        stream.send(FrameType.datagramCount.rawValue, [2])
        stream.send(FrameType.status.rawValue, status(), end: true)
        #expect(try await call.receiveTimed() == nil)
    }

    @Test func aMessageStreamIsStampedFromItsFirstByte() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(droppableMethod, options: timed)
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        stream.send(FrameType.headers.rawValue)
        var bytes: [UInt8] = []
        Varint.append(messageStreamType, to: &bytes)
        Varint.append(1, to: &bytes)
        bytes += [0x21, 1, 9]
        let frame = messageFrame("on a stream of its own")
        bytes += frame
        // The first read brings the prefix, the unknown frame and two bytes of the message frame.
        let split = bytes.count - frame.count + 2
        let messages = flows.openToClient()
        messages.sendRaw(Array(bytes[..<split]), at: at(1))
        messages.sendRaw(Array(bytes[split...]), end: true, at: at(2))
        let received = try #require(try await call.receiveTimed())
        #expect(received.message.value == "on a stream of its own")
        #expect(received.timing == timing(1, 2, wireSize: frame.count, laterBytes: frame.count - 2))
        #expect(messages.recordsArrivals)
        await call.closeSend()
        stream.send(FrameType.streamCount.rawValue, [1])
        stream.send(FrameType.status.rawValue, status(), end: true)
        #expect(try await call.receiveTimed() == nil)
    }

    @Test func unknownFramesOnTheCallsStreamDoNotGrowItsArrivalLog() async throws {
        let (channel, connection) = try makeChannel()
        let call = channel.serverStream(serverStreamMethod, text("go"), options: timed)
        let largest = Mutex(0)
        call.core.observeArrivals { count in largest.withLock { $0 = max($0, count) } }
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        stream.send(FrameType.headers.rawValue, at: at(0))
        // Each unknown frame comes in a read of its own, which the client takes before the next.
        for index in 1...200 {
            stream.sendRaw([0x21, 1, 9], at: at(index))
            try await eventually("the unknown frame is read") { stream.unread == 0 }
        }
        stream.send(FrameType.message.rawValue, encoded("after"), at: at(201))
        let received = try #require(try await call.receiveTimed())
        #expect(received.message.value == "after")
        #expect(received.timing?.firstByteAt == at(201))
        let held = largest.withLock { $0 }
        #expect(held <= 2)
        stream.send(FrameType.status.rawValue, status(), end: true)
        #expect(try await call.receiveTimed() == nil)
    }

    @Test func unknownFramesOnAMessageStreamDoNotGrowItsArrivalLog() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(droppableMethod, options: timed)
        let largest = Mutex(0)
        call.core.observeArrivals { count in largest.withLock { $0 = max($0, count) } }
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        stream.send(FrameType.headers.rawValue)
        var prefix: [UInt8] = []
        Varint.append(messageStreamType, to: &prefix)
        Varint.append(1, to: &prefix)
        let messages = flows.openToClient()
        messages.sendRaw(prefix, at: at(0))
        // Unknown frames before the message, then the message, then unknown frames after it, each in
        // a read of its own.
        var instant = 1
        for _ in 0..<100 {
            messages.sendRaw([0x21, 1, 9], at: at(instant))
            instant += 1
            try await eventually("the unknown frame is read") { messages.unread == 0 }
        }
        let frame = messageFrame("between")
        let messageAt = instant
        messages.sendRaw(frame, at: at(messageAt))
        instant += 1
        try await eventually("the message frame is read") { messages.unread == 0 }
        for _ in 0..<100 {
            messages.sendRaw([0x21, 1, 9], at: at(instant))
            instant += 1
            try await eventually("the unknown frame is read") { messages.unread == 0 }
        }
        messages.sendRaw([], end: true)
        let received = try #require(try await call.receiveTimed())
        #expect(received.message.value == "between")
        #expect(received.timing == timing(messageAt, messageAt, wireSize: frame.count, laterBytes: 0))
        let held = largest.withLock { $0 }
        #expect(held <= 2)
        await call.closeSend()
        stream.send(FrameType.streamCount.rawValue, [1])
        stream.send(FrameType.status.rawValue, status(), end: true)
        #expect(try await call.receiveTimed() == nil)
    }

    @Test func untimedCallsMessageStreamsAndDatagramsAreNotStamped() async throws {
        let (channel, connection, flows) = try makeFlowChannel()
        let call = channel.bidiStream(unreliableMethod)
        let stream = await connection.accept()
        _ = await stream.receiveFrame()
        stream.send(FrameType.headers.rawValue)
        flows.sendToClient(encodeDatagram(flow: 1, frame: messageFrame("datagram")))
        let datagram = try #require(try await call.receiveTimed())
        #expect(datagram.message.value == "datagram" && datagram.timing == nil)
        let messages = flows.openToClient()
        messages.sendRaw(encodeMessageStream(flow: 1, frame: messageFrame("streamed")), end: true)
        let streamed = try #require(try await call.receiveTimed())
        #expect(streamed.message.value == "streamed" && streamed.timing == nil)
        #expect(!messages.recordsArrivals && messages.timedReads == 0)
        await call.closeSend()
        stream.send(FrameType.datagramCount.rawValue, [1])
        stream.send(FrameType.streamCount.rawValue, [1])
        stream.send(FrameType.status.rawValue, status(), end: true)
        #expect(try await call.receiveTimed() == nil)
    }
}
