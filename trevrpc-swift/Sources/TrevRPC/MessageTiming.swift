// Message arrival timing: when each response message of a call that opts in arrived, and how many
// bytes it took on the wire. See Message Arrival Timing in the wiki's Connection Lifecycle page.
//
// A call started with `CallOptions(messageTiming: true)` asks its transport to stamp the reads that
// bring the bytes of its streams (`ClientStream.recordArrivals()` and `readTimed()`), and resolves a
// message's timing from those stamps once its frame is parsed. A call that does not opt in stamps
// nothing, and reads the clock never.

public import SwiftProtobuf

/// Says when a received response message arrived, and how many bytes it took on the wire.
/// ``ServerStreamingCall/receiveTimed()`` and ``BidiStreamingCall/receiveTimed()`` return it with
/// each message of a call started with ``CallOptions/messageTiming``, and `nil` for the others.
///
/// The times are instants of the `ContinuousClock`, taken when the runtime read the bytes from the
/// transport: only their differences, and differences to other instants of that clock, mean
/// anything. A message that arrived as a datagram arrived at once, so its two times are equal. A
/// call reads its stream ahead of its caller, up to 32 messages or 1 MiB, so a caller that falls
/// behind does not squeeze the times together until that read-ahead and the stream's flow control
/// hold the server back; messages on message streams and in datagrams are stamped as they arrive.
/// Over QMux a read is a QMux record, and over native QUIC what one read of the stream took from
/// swift-nio-quic.
///
/// To estimate how fast the network delivers, divide ``laterBytes`` by the time from
/// ``firstByteAt`` to ``lastByteAt``: the bytes of the first read may have waited in a buffer, so
/// they say nothing about how long they took to arrive. A message that arrived in one read has no
/// later bytes, and gives no estimate.
public struct MessageTiming: Sendable, Hashable {
    /// When the read that brought the first byte of the message's frame returned.
    public var firstByteAt: ContinuousClock.Instant
    /// When the read that brought the last byte of the message's frame returned.
    public var lastByteAt: ContinuousClock.Instant
    /// The size of the message's frame as it arrived, header included, and compressed if the message
    /// was. The prefix of a message stream and the flow ID of a datagram are not part of it.
    public var wireSize: Int
    /// How many of the ``wireSize`` bytes arrived after the read that brought the first byte.
    public var laterBytes: Int

    public init(
        firstByteAt: ContinuousClock.Instant, lastByteAt: ContinuousClock.Instant, wireSize: Int, laterBytes: Int
    ) {
        self.firstByteAt = firstByteAt
        self.lastByteAt = lastByteAt
        self.wireSize = wireSize
        self.laterBytes = laterBytes
    }

    /// The timing of a message frame of `wireSize` bytes in a datagram that arrived at `at`.
    static func datagram(at: ContinuousClock.Instant, wireSize: Int) -> MessageTiming {
        MessageTiming(firstByteAt: at, lastByteAt: at, wireSize: wireSize, laterBytes: 0)
    }
}

// MARK: Transports

/// One read of a stream's transport that returned bytes: how many, and when it returned.
public struct ArrivedRead: Sendable, Hashable {
    public var size: Int
    public var at: ContinuousClock.Instant

    public init(size: Int, at: ContinuousClock.Instant) {
        self.size = size
        self.at = at
    }
}

/// What ``ClientStream/readTimed()`` returns: the bytes, and the transport's reads that brought
/// them, in order, whose sizes add up to the bytes'.
public struct TimedBytes: Sendable, Hashable {
    public var bytes: [UInt8]
    public var reads: [ArrivedRead]

    public init(bytes: [UInt8], reads: [ArrivedRead]) {
        self.bytes = bytes
        self.reads = reads
    }
}

extension ClientStream {
    /// A transport that cannot stamp its reads earlier needs no warning: ``readTimed()`` stamps them
    /// as they are returned.
    public func recordArrivals() {}

    /// The bytes ``read()`` returns, stamped as it returns them, for a transport that cannot stamp
    /// them where they arrive.
    public func readTimed() async throws -> TimedBytes? {
        guard let bytes = try await read() else { return nil }
        return TimedBytes(bytes: bytes, reads: [ArrivedRead(size: bytes.count, at: .now)])
    }

    /// The next bytes received, as ``read()`` returns them; with a log, read with ``readTimed()``,
    /// whose reads the log records. Bytes a transport returned without a stamp count as read now.
    func read(recording log: inout ArrivalLog?) async throws -> [UInt8]? {
        guard log != nil else { return try await read() }
        guard let timed = try await readTimed() else { return nil }
        var stamped = 0
        for read in timed.reads {
            log!.add(read.size, at: read.at)
            stamped += read.size
        }
        if stamped < timed.bytes.count {
            log!.add(timed.bytes.count - stamped, at: .now)
        }
        return timed.bytes
    }
}

// MARK: Resolving frames

/// When the reads that brought the bytes of one stream returned, for a parser that reads the stream
/// in pieces and may be behind: each read is its end offset in the stream and its time, and reads
/// of the same time are one.
///
/// ``frame(_:)`` resolves a frame from its offsets and forgets the reads before it, so frames must
/// be resolved in stream order.
struct ArrivalLog {
    private var reads: [(end: Int, at: ContinuousClock.Instant)] = []
    private var head = 0
    /// The bytes of the stream recorded so far.
    private(set) var received = 0

    /// Records a read of `size` bytes that returned at `at`.
    mutating func add(_ size: Int, at: ContinuousClock.Instant) {
        guard size > 0 else { return }
        received += size
        if reads.count > head && reads[reads.count - 1].at == at {
            reads[reads.count - 1].end = received
        } else {
            reads.append((received, at))
        }
    }

    /// How many reads the log holds: those not discarded yet.
    var count: Int { reads.count - head }

    /// Forgets the reads that ended at or before the stream offset `offset`, which no frame still
    /// to resolve can start in: a parser calls it as it consumes the stream, so that frames it never
    /// resolves, as unknown ones, do not grow the log.
    mutating func discard(upTo offset: Int) {
        while head < reads.count && reads[head].end <= offset {
            head += 1
        }
        if head >= 32 && head * 2 >= reads.count {
            reads.removeFirst(head)
            head = 0
        }
    }

    /// The timing of the frame at the stream offsets `span`, `nil` unless the recorded reads cover
    /// it.
    mutating func frame(_ span: Range<Int>) -> MessageTiming? {
        discard(upTo: span.lowerBound)
        guard !span.isEmpty, head < reads.count, received >= span.upperBound else { return nil }
        let first = reads[head]
        var last = first.at
        var index = head
        while reads[index].end < span.upperBound {
            index += 1
            last = reads[index].at
        }
        return MessageTiming(
            firstByteAt: first.at, lastByteAt: last, wireSize: span.count,
            laterBytes: max(0, span.upperBound - first.end))
    }
}

// MARK: Calls

/// The responses of a streaming call with when each arrived, as `receiveTimed()` returns them: an
/// `AsyncSequence` that ends after the final OK status and throws the call's ``RPCError``
/// otherwise, or when the iterating task is cancelled. It keeps its call alive.
public struct TimedResponses<Response: SwiftProtobuf.Message>: AsyncSequence, Sendable {
    public typealias Element = (message: Response, timing: MessageTiming?)

    let next: @Sendable () async throws(RPCError) -> Element?

    public struct AsyncIterator: AsyncIteratorProtocol {
        let next: @Sendable () async throws(RPCError) -> Element?

        public mutating func next() async throws -> Element? {
            try await next()
        }
    }

    public func makeAsyncIterator() -> AsyncIterator {
        AsyncIterator(next: next)
    }
}

extension CallCore {
    /// The next response message with its timing, decoded, or `nil` after the final OK status.
    func receiveTimed<Response: SwiftProtobuf.Message>(as type: Response.Type = Response.self) async throws(RPCError)
        -> (message: Response, timing: MessageTiming?)?
    {
        guard let (payload, timing) = try await receivePayload() else { return nil }
        return (try deserialize(payload), timing)
    }
}

extension ServerStreamingCall {
    /// The next response message with when it arrived (see ``MessageTiming``), or `nil` after the
    /// final OK status. The timing is `nil` unless the call was started with
    /// ``CallOptions/messageTiming``. A cancelled task gets no response, as with ``receive()``.
    public func receiveTimed() async throws(RPCError) -> (message: Response, timing: MessageTiming?)? {
        try await core.receiveTimed()
    }

    /// The responses with when each arrived, as ``receiveTimed()`` returns them.
    public func timed() -> TimedResponses<Response> {
        TimedResponses { () async throws(RPCError) in try await self.receiveTimed() }
    }
}

extension BidiStreamingCall {
    /// The next response message with when it arrived (see ``MessageTiming``), or `nil` after the
    /// final OK status. The timing is `nil` unless the call was started with
    /// ``CallOptions/messageTiming``. A cancelled task gets no response, as with ``receive()``.
    public func receiveTimed() async throws(RPCError) -> (message: Response, timing: MessageTiming?)? {
        try await core.receiveTimed()
    }

    /// The responses with when each arrived, as ``receiveTimed()`` returns them.
    public func timed() -> TimedResponses<Response> {
        TimedResponses { () async throws(RPCError) in try await self.receiveTimed() }
    }
}
