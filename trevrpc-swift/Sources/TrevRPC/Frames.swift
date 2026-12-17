// TrevRPC frames: a QUIC varint type, a QUIC varint length, and a payload.

/// The known frame types.
enum FrameType: UInt64 {
    case message = 0x00
    case request = 0x01
    case headers = 0x02
    case status = 0x03
    case zstdMessage = 0x04
    case zstdStreamMessage = 0x05
    case answer = 0x06
    case datagramCount = 0x07
    case streamCount = 0x08
    case priorityUpdate = 0x09
    case fieldMessage = 0x0a
    case zstdFieldMessage = 0x0b
}

/// The default limit on a frame's payload, in bytes.
public let defaultMaxFrameSize = 4 * 1024 * 1024

/// Two 8-byte varints: a stream receive window of the frame size plus this always fits a frame.
let maxFrameHeaderSize = 16

/// The largest connection receive window derived from stream windows.
let maxConnectionWindow = 16 * 1024 * 1024

/// How many streams' windows a client's connection receive window holds, as far as
/// `maxConnectionWindow` allows. One stream must not be able to take all of the connection's
/// credit: a stream that may hold a whole frame unread would otherwise fill the connection window by
/// itself, and every other response on the connection would wait for credit behind it.
let clientReceiveStreams = 64

/// The receive windows a client's transport grants, for its largest frame.
public enum ReceiveWindows {
    /// A stream's receive window: a whole frame and its header, so a frame always arrives even when
    /// the call reads nothing until it has.
    public static func stream(maxFrameSize: Int) -> Int {
        maxFrameSize + maxFrameHeaderSize
    }

    /// The connection's receive window: room for 64 stream windows, at most 16 MiB, and never less
    /// than one stream window.
    public static func connection(maxFrameSize: Int) -> Int {
        let stream = stream(maxFrameSize: maxFrameSize)
        return max(stream, min(maxConnectionWindow, stream * clientReceiveStreams))
    }
}

/// A known frame: its type and payload.
struct Frame: Hashable {
    var type: FrameType
    var payload: [UInt8]
}

/// Appends a frame with minimal varints.
func appendFrame<C: Collection>(_ type: FrameType, _ payload: C, to out: inout [UInt8]) where C.Element == UInt8 {
    Varint.append(type.rawValue, to: &out)
    Varint.append(UInt64(payload.count), to: &out)
    out.append(contentsOf: payload)
}

/// Encodes a frame with minimal varints.
func encodeFrame<C: Collection>(_ type: FrameType, _ payload: C) -> [UInt8] where C.Element == UInt8 {
    var out: [UInt8] = []
    out.reserveCapacity(Varint.length(type.rawValue) + Varint.length(UInt64(payload.count)) + payload.count)
    appendFrame(type, payload, to: &out)
    return out
}

/// Reads frames from a byte stream that arrives in pieces. Frames of unknown type are skipped. A
/// declared length over the limit fails with `RESOURCE_EXHAUSTED` before the payload is buffered,
/// whatever the frame's type.
struct FrameReader {
    private var buffer: [UInt8] = []
    private var offset = 0
    /// The bytes of the stream dropped from the front of `buffer`.
    private var discarded = 0
    private let maxFrameSize: Int
    /// The stream offsets of the frame ``next()`` returned last, header included.
    private(set) var lastFrame = 0..<0

    init(maxFrameSize: Int = defaultMaxFrameSize) {
        self.maxFrameSize = maxFrameSize
    }

    /// The bytes received but not yet read as part of a frame.
    var buffered: Int { buffer.count - offset }

    /// The stream offset of the next frame to read: every frame before it was returned or skipped.
    var consumed: Int { discarded + offset }

    /// Appends received bytes.
    mutating func feed<C: Collection>(_ data: C) where C.Element == UInt8 {
        if offset > 0 && offset * 2 >= buffer.count {
            buffer.removeFirst(offset)
            discarded += offset
            offset = 0
        }
        buffer.append(contentsOf: data)
    }

    /// The next known frame, or `nil` until more bytes arrive.
    mutating func next() throws(RPCError) -> Frame? {
        while true {
            let start = offset
            guard let (type, afterType) = Varint.decode(buffer, at: offset),
                let (length, afterLength) = Varint.decode(buffer, at: afterType)
            else {
                return nil
            }
            guard length <= UInt64(maxFrameSize) else {
                throw RPCError(
                    .resourceExhausted, "frame of \(length) bytes exceeds the \(maxFrameSize)-byte limit")
            }
            let end = afterLength + Int(length)
            guard end <= buffer.count else { return nil }
            offset = end
            if let known = FrameType(rawValue: type) {
                lastFrame = discarded + start..<discarded + end
                return Frame(type: known, payload: Array(buffer[afterLength..<end]))
            }
        }
    }
}
