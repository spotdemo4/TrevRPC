// The wire formats of a call's flow: datagram payloads and message streams. See Datagram Payload
// and Message Stream Format in the protocol specification.

/// The type of a message stream, the first varint of a unidirectional stream.
let messageStreamType: UInt64 = 0x00

/// A datagram of flow `flow` carrying one encoded MESSAGE frame.
func encodeDatagram(flow: UInt64, frame: [UInt8]) -> [UInt8] {
    var out: [UInt8] = []
    out.reserveCapacity(Varint.length(flow) + frame.count)
    Varint.append(flow, to: &out)
    out.append(contentsOf: frame)
    return out
}

/// The bytes of a message stream of flow `flow`, from its type to its end, carrying one encoded
/// MESSAGE frame.
func encodeMessageStream(flow: UInt64, frame: [UInt8]) -> [UInt8] {
    var out: [UInt8] = []
    out.reserveCapacity(1 + Varint.length(flow) + frame.count)
    Varint.append(messageStreamType, to: &out)
    Varint.append(flow, to: &out)
    out.append(contentsOf: frame)
    return out
}

/// A datagram's flow ID and where its frames start, or `nil` for one that names no flow (a
/// truncated ID, or flow 0).
func datagramFlow(_ datagram: [UInt8]) -> (flow: UInt64, frames: Int)? {
    guard let (flow, start) = Varint.decode(datagram, at: 0), flow != 0 else { return nil }
    return (flow, start)
}

/// The message frames (MESSAGE and ZSTD_MESSAGE) of a datagram's frames, each with its size on the
/// wire, header included, or `nil` for a datagram to drop whole: frames that do not exactly fill it,
/// or a ZSTD_STREAM_MESSAGE, FIELD_MESSAGE or ZSTD_FIELD_MESSAGE. Other frame types, known or not,
/// are skipped.
func datagramFrames(_ datagram: [UInt8], from start: Int) -> [(frame: Frame, wireSize: Int)]? {
    var frames: [(frame: Frame, wireSize: Int)] = []
    var offset = start
    while offset < datagram.count {
        guard let (rawType, afterType) = Varint.decode(datagram, at: offset),
            let (length, afterLength) = Varint.decode(datagram, at: afterType),
            length <= UInt64(datagram.count - afterLength)
        else { return nil }
        let end = afterLength + Int(length)
        switch FrameType(rawValue: rawType) {
        case .zstdStreamMessage, .fieldMessage, .zstdFieldMessage: return nil
        case .message, .zstdMessage:
            frames.append(
                (Frame(type: FrameType(rawValue: rawType)!, payload: Array(datagram[afterLength..<end])), end - offset))
        default: break
        }
        offset = end
    }
    return frames
}

/// What a received unidirectional stream turned out to be.
enum MessageStreamResult: Equatable {
    /// A complete message stream: its one message frame, a MESSAGE or a ZSTD_MESSAGE.
    case received(Frame)
    /// A message stream that breaks the protocol, which fails its call.
    case invalid(String)
    /// A message stream with a frame over the frame size limit, which fails its call with
    /// `RESOURCE_EXHAUSTED`.
    case overLimit(String)
    /// A stream that belongs to no call: another type, flow 0, or an end before the flow ID.
    case ignored
}

/// Reads one unidirectional stream that arrives in pieces: first its type and flow ID, which say
/// which call it belongs to, then, once ``maxFrameSize`` is set, its frames.
///
/// The reader buffers at most the message frame, whose declared length is checked against the limit
/// before its payload is buffered. Unknown frames are skipped as they arrive.
struct MessageStreamReader {
    /// The frame size limit, which the call whose flow the stream names sets: frames are read only
    /// once it is set.
    var maxFrameSize: Int?
    /// The stream's flow ID, once its type and flow ID arrived and it is a message stream.
    private(set) var flow: UInt64?
    /// The stream offsets of the message frame, header included, once its header arrived.
    private(set) var messageSpan: Range<Int>?
    private var buffer: [UInt8] = []
    /// The bytes of the stream dropped from the front of `buffer`.
    private var consumed = 0
    /// Payload bytes of an unknown frame still to skip.
    private var skip = 0
    /// The type and length of the message frame whose payload is being collected.
    private var wanted: (FrameType, Int)?
    private var message: Frame?
    private(set) var result: MessageStreamResult?

    /// The stream offset of the bytes not scanned yet.
    var scanned: Int { consumed }

    /// Whether the message frame arrived whole.
    var hasMessage: Bool { message != nil }

    init() {}

    /// Takes received bytes. Returns the stream's result once the bytes so far decide it, which for
    /// a stream to accept is only at ``finish()``, and `nil` until then.
    mutating func feed(_ data: [UInt8]) -> MessageStreamResult? {
        if let result { return result }
        buffer.append(contentsOf: data)
        if flow == nil {
            guard let (type, afterType) = Varint.decode(buffer, at: 0) else { return nil }
            guard type == messageStreamType else { return decide(.ignored) }
            guard let (id, afterFlow) = Varint.decode(buffer, at: afterType) else { return nil }
            guard id != 0 else { return decide(.ignored) }
            flow = id
            buffer.removeFirst(afterFlow)
            consumed += afterFlow
        }
        guard maxFrameSize != nil else { return nil }
        return scan()
    }

    /// Takes the end of the stream and returns its result.
    mutating func finish() -> MessageStreamResult {
        if let result { return result }
        guard flow != nil else { return decide(.ignored) }
        if maxFrameSize != nil, let result = scan() { return result }
        if wanted != nil || skip > 0 || !buffer.isEmpty { return decide(.invalid("truncated frame")) }
        guard let message else { return decide(.invalid("no message")) }
        return decide(.received(message))
    }

    private mutating func scan() -> MessageStreamResult? {
        let limit = maxFrameSize!
        var offset = 0
        defer {
            if result == nil {
                buffer.removeFirst(offset)
                consumed += offset
            }
        }
        while true {
            if skip > 0 {
                let skipped = min(skip, buffer.count - offset)
                offset += skipped
                skip -= skipped
                if skip > 0 { return nil }
            }
            if let (type, length) = wanted {
                guard buffer.count - offset >= length else { return nil }
                message = Frame(type: type, payload: Array(buffer[offset..<offset + length]))
                offset += length
                wanted = nil
            }
            let start = offset
            guard let (rawType, afterType) = Varint.decode(buffer, at: offset),
                let (length, afterLength) = Varint.decode(buffer, at: afterType)
            else { return nil }
            guard length <= UInt64(limit) else {
                return decide(.overLimit("frame of \(length) bytes exceeds the \(limit)-byte limit"))
            }
            switch FrameType(rawValue: rawType) {
            case .message?, .zstdMessage?:
                if message != nil { return decide(.invalid("more than one message")) }
                wanted = (FrameType(rawValue: rawType)!, Int(length))
                messageSpan = consumed + start..<consumed + afterLength + Int(length)
            case let known?:
                return decide(.invalid("frame of type \(known.rawValue)"))
            case nil:
                skip = Int(length)
            }
            offset = afterLength
        }
    }

    private mutating func decide(_ result: MessageStreamResult) -> MessageStreamResult {
        self.result = result
        buffer = []
        message = nil
        wanted = nil
        skip = 0
        return result
    }
}
