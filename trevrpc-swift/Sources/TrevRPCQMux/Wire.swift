// QMux over TLS (draft-ietf-quic-qmux-02): records carrying QUIC frames behind a `Size` prefix,
// and the QX_TRANSPORT_PARAMETERS each endpoint sends first. See wiki/TCP-Fallback.md.

import NIOCore
import TrevRPC

/// The TLS ALPN of native TrevRPC over QMux over TLS, wire version 1.
public let qmuxALPN = "qmux-02.trevrpc-1"

enum FrameCode {
    static let transportParameters: UInt64 = 0x3F51_5330_0D0A_0D0A
    static let ping: UInt64 = 0x348C_6752_9EF8_C7BD
    static let pingResponse: UInt64 = 0x348C_6752_9EF8_C7BE
    static let padding: UInt64 = 0x00
    static let resetStream: UInt64 = 0x04
    static let stopSending: UInt64 = 0x05
    /// Through 0x0f: the low bits are FIN, LEN and OFF.
    static let stream: UInt64 = 0x08
    static let maxData: UInt64 = 0x10
    static let maxStreamData: UInt64 = 0x11
    static let maxStreamsBidi: UInt64 = 0x12
    static let maxStreamsUni: UInt64 = 0x13
    static let dataBlocked: UInt64 = 0x14
    static let streamDataBlocked: UInt64 = 0x15
    static let streamsBlockedBidi: UInt64 = 0x16
    static let streamsBlockedUni: UInt64 = 0x17
    static let connectionClose: UInt64 = 0x1C
    static let applicationClose: UInt64 = 0x1D
    static let datagram: UInt64 = 0x30
    static let datagramWithLength: UInt64 = 0x31

    static let fin: UInt64 = 0x01
    static let length: UInt64 = 0x02
    static let offset: UInt64 = 0x04
}

/// The max_record_size a peer may assume until the transport parameters say otherwise, and the
/// smallest one a peer may advertise.
let defaultMaxRecordSize: UInt64 = 16382

/// The largest record TrevRPC endpoints accept and send.
let recordSize = 64 * 1024

let maxStreamCount: UInt64 = 1 << 60
let maxReasonLength = 256

/// QUIC transport error codes (RFC 9000, section 20.1) that QMux uses.
enum TransportError: UInt64 {
    case noError = 0x00
    case internalError = 0x01
    case flowControl = 0x03
    case streamLimit = 0x04
    case streamState = 0x05
    case finalSize = 0x06
    case frameEncoding = 0x07
    case transportParameter = 0x08
    case protocolViolation = 0x0A
}

/// A QMux protocol error, which closes the connection with a transport CONNECTION_CLOSE.
struct QMuxError: Error, CustomStringConvertible {
    var code: TransportError
    var frameType: UInt64
    var reason: String

    init(_ code: TransportError, _ frameType: UInt64, _ reason: String) {
        self.code = code
        self.frameType = frameType
        self.reason = reason
    }

    var description: String { "\(code): \(reason)" }
}

// MARK: Encoding

func appendVarints(_ values: UInt64..., to out: inout [UInt8]) {
    for value in values { Varint.append(value, to: &out) }
}

/// A STREAM frame. It always carries an explicit length, so more frames may follow.
func appendStreamFrame<C: Collection>(
    _ streamID: UInt64, offset: UInt64, _ data: C, fin: Bool, to out: inout [UInt8]
) where C.Element == UInt8 {
    let type = FrameCode.stream | FrameCode.length | (offset > 0 ? FrameCode.offset : 0) | (fin ? FrameCode.fin : 0)
    if offset > 0 {
        appendVarints(type, streamID, offset, UInt64(data.count), to: &out)
    } else {
        appendVarints(type, streamID, UInt64(data.count), to: &out)
    }
    out.append(contentsOf: data)
}

func resetStreamFrame(_ streamID: UInt64, code: UInt64, finalSize: UInt64) -> [UInt8] {
    var out: [UInt8] = []
    appendVarints(FrameCode.resetStream, streamID, code, finalSize, to: &out)
    return out
}

func stopSendingFrame(_ streamID: UInt64, code: UInt64) -> [UInt8] {
    var out: [UInt8] = []
    appendVarints(FrameCode.stopSending, streamID, code, to: &out)
    return out
}

func maxDataFrame(_ maximum: UInt64) -> [UInt8] {
    var out: [UInt8] = []
    appendVarints(FrameCode.maxData, maximum, to: &out)
    return out
}

func maxStreamDataFrame(_ streamID: UInt64, _ maximum: UInt64) -> [UInt8] {
    var out: [UInt8] = []
    appendVarints(FrameCode.maxStreamData, streamID, maximum, to: &out)
    return out
}

func maxStreamsBidiFrame(_ maximum: UInt64) -> [UInt8] {
    var out: [UInt8] = []
    appendVarints(FrameCode.maxStreamsBidi, maximum, to: &out)
    return out
}

func applicationCloseFrame(code: UInt64, reason: String) -> [UInt8] {
    let data = Array(reason.utf8.prefix(maxReasonLength))
    var out: [UInt8] = []
    appendVarints(FrameCode.applicationClose, code, UInt64(data.count), to: &out)
    out.append(contentsOf: data)
    return out
}

func transportCloseFrame(code: UInt64, frameType: UInt64, reason: String) -> [UInt8] {
    let data = Array(reason.utf8.prefix(maxReasonLength))
    var out: [UInt8] = []
    appendVarints(FrameCode.connectionClose, code, frameType, UInt64(data.count), to: &out)
    out.append(contentsOf: data)
    return out
}

func pingFrame(_ type: UInt64, sequence: UInt64) -> [UInt8] {
    var out: [UInt8] = []
    appendVarints(type, sequence, to: &out)
    return out
}

/// A record of QMux over TLS: its `Size`, then its frames.
func record(_ frames: [UInt8]) -> [UInt8] {
    var out: [UInt8] = []
    out.reserveCapacity(frames.count + 4)
    Varint.append(UInt64(frames.count), to: &out)
    out.append(contentsOf: frames)
    return out
}

/// `record(frames)`, written straight into a buffer for the channel.
func recordBuffer(_ frames: [UInt8], _ allocator: ByteBufferAllocator) -> ByteBuffer {
    var buffer = allocator.buffer(capacity: frames.count + 8)
    var size: [UInt8] = []
    Varint.append(UInt64(frames.count), to: &size)
    buffer.writeBytes(size)
    buffer.writeBytes(frames)
    return buffer
}

// MARK: Decoding

/// One decoded frame; only the fields of its type are set.
struct QMuxFrame {
    var type: UInt64
    var streamID: UInt64 = 0
    var offset: UInt64 = 0
    var data: ArraySlice<UInt8> = []
    var fin = false
    var code: UInt64 = 0
    var finalSize: UInt64 = 0
    var maximum: UInt64 = 0
    var frameType: UInt64 = 0
    var reason: ArraySlice<UInt8> = []
    var sequence: UInt64 = 0
}

/// Decodes the frames of one record. Frames QMux forbids, and extensions it does not implement,
/// are FRAME_ENCODING_ERRORs, as are truncated ones.
func parseFrames(_ data: [UInt8]) throws(QMuxError) -> [QMuxFrame] {
    var frames: [QMuxFrame] = []
    var position = 0
    let end = data.count

    func varint(_ type: UInt64) throws(QMuxError) -> UInt64 {
        guard let (value, next) = Varint.decode(data, at: position) else {
            throw QMuxError(.frameEncoding, type, "truncated frame")
        }
        position = next
        return value
    }

    func take(_ type: UInt64, _ length: UInt64) throws(QMuxError) -> ArraySlice<UInt8> {
        guard length <= UInt64(end - position) else {
            throw QMuxError(.frameEncoding, type, "truncated frame")
        }
        defer { position += Int(length) }
        return data[position..<position + Int(length)]
    }

    while position < end {
        let type = try varint(0)
        var frame = QMuxFrame(type: type)
        switch type {
        case FrameCode.padding:
            break
        case FrameCode.stream...(FrameCode.stream | 0x07):
            frame.streamID = try varint(type)
            if type & FrameCode.offset != 0 { frame.offset = try varint(type) }
            let length = type & FrameCode.length != 0 ? try varint(type) : UInt64(end - position)
            frame.data = try take(type, length)
            frame.fin = type & FrameCode.fin != 0
            guard frame.offset + UInt64(frame.data.count) <= Varint.max else {
                throw QMuxError(.frameEncoding, type, "stream data beyond the maximum")
            }
        case FrameCode.resetStream:
            frame.streamID = try varint(type)
            frame.code = try varint(type)
            frame.finalSize = try varint(type)
        case FrameCode.stopSending:
            frame.streamID = try varint(type)
            frame.code = try varint(type)
        case FrameCode.maxData, FrameCode.dataBlocked, FrameCode.maxStreamsBidi, FrameCode.maxStreamsUni,
            FrameCode.streamsBlockedBidi, FrameCode.streamsBlockedUni:
            frame.maximum = try varint(type)
        case FrameCode.maxStreamData, FrameCode.streamDataBlocked:
            frame.streamID = try varint(type)
            frame.maximum = try varint(type)
        case FrameCode.connectionClose, FrameCode.applicationClose:
            frame.code = try varint(type)
            if type == FrameCode.connectionClose { frame.frameType = try varint(type) }
            frame.reason = try take(type, try varint(type))
        case FrameCode.datagram, FrameCode.datagramWithLength:
            let length = type == FrameCode.datagramWithLength ? try varint(type) : UInt64(end - position)
            frame.data = try take(type, length)
        case FrameCode.transportParameters:
            frame.data = try take(type, try varint(type))
        case FrameCode.ping, FrameCode.pingResponse:
            frame.sequence = try varint(type)
        default:
            throw QMuxError(.frameEncoding, type, "frame type 0x\(String(type, radix: 16)) is not allowed in QMux")
        }
        frames.append(frame)
    }
    return frames
}

// MARK: Transport parameters

/// The transport parameters of an endpoint's QX_TRANSPORT_PARAMETERS frame. Zero fields are left
/// out of the frame, and take the protocol default: no credit, no streams, no datagrams.
struct Parameters: Equatable {
    /// In milliseconds; zero for none.
    var maxIdleTimeout: UInt64 = 0
    var initialMaxData: UInt64 = 0
    var initialMaxStreamDataBidiLocal: UInt64 = 0
    var initialMaxStreamDataBidiRemote: UInt64 = 0
    var initialMaxStreamDataUni: UInt64 = 0
    var initialMaxStreamsBidi: UInt64 = 0
    var initialMaxStreamsUni: UInt64 = 0
    var maxDatagramFrameSize: UInt64 = 0
    var maxRecordSize: UInt64 = defaultMaxRecordSize

    static let idleTimeoutID: UInt64 = 0x01
    static let initialMaxDataID: UInt64 = 0x04
    static let initialMaxStreamDataBidiLocalID: UInt64 = 0x05
    static let initialMaxStreamDataBidiRemoteID: UInt64 = 0x06
    static let initialMaxStreamDataUniID: UInt64 = 0x07
    static let initialMaxStreamsBidiID: UInt64 = 0x08
    static let initialMaxStreamsUniID: UInt64 = 0x09
    static let maxDatagramFrameSizeID: UInt64 = 0x20
    static let maxRecordSizeID: UInt64 = 0x0571_C594_29CD_0845
    /// Parameters that only make sense over QUIC packets (RFC 9000, section 18.2).
    static let forbidden: Set<UInt64> = [0x00, 0x02, 0x03, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10]

    private var fields: [(UInt64, UInt64)] {
        [
            (Self.idleTimeoutID, maxIdleTimeout),
            (Self.initialMaxDataID, initialMaxData),
            (Self.initialMaxStreamDataBidiLocalID, initialMaxStreamDataBidiLocal),
            (Self.initialMaxStreamDataBidiRemoteID, initialMaxStreamDataBidiRemote),
            (Self.initialMaxStreamDataUniID, initialMaxStreamDataUni),
            (Self.initialMaxStreamsBidiID, initialMaxStreamsBidi),
            (Self.initialMaxStreamsUniID, initialMaxStreamsUni),
            (Self.maxDatagramFrameSizeID, maxDatagramFrameSize),
            (Self.maxRecordSizeID, maxRecordSize),
        ]
    }

    /// The QX_TRANSPORT_PARAMETERS frame advertising these parameters.
    func encode() -> [UInt8] {
        var body: [UInt8] = []
        for (id, value) in fields where value != 0 {
            appendVarints(id, UInt64(Varint.length(value)), value, to: &body)
        }
        var out: [UInt8] = []
        appendVarints(FrameCode.transportParameters, UInt64(body.count), to: &out)
        out.append(contentsOf: body)
        return out
    }

    /// Decodes the body of a peer's QX_TRANSPORT_PARAMETERS frame. Parameters that only make sense
    /// over QUIC packets are refused, and unknown ones ignored.
    static func decode(_ body: ArraySlice<UInt8>) throws(QMuxError) -> Parameters {
        func error(_ reason: String) -> QMuxError {
            QMuxError(.transportParameter, FrameCode.transportParameters, reason)
        }
        let body = Array(body)
        var parameters = Parameters()
        var seen: Set<UInt64> = []
        var position = 0
        while position < body.count {
            guard let (id, afterID) = Varint.decode(body, at: position) else {
                throw error("truncated transport parameter ID")
            }
            guard let (length, afterLength) = Varint.decode(body, at: afterID),
                length <= UInt64(body.count - afterLength)
            else {
                throw error("truncated transport parameter 0x\(String(id, radix: 16))")
            }
            let value = Array(body[afterLength..<afterLength + Int(length)])
            position = afterLength + Int(length)
            guard seen.insert(id).inserted else {
                throw error("duplicate transport parameter 0x\(String(id, radix: 16))")
            }
            guard !forbidden.contains(id) else {
                throw error("transport parameter 0x\(String(id, radix: 16)) is not allowed in QMux")
            }
            let keyPath: WritableKeyPath<Parameters, UInt64>? =
                switch id {
                case idleTimeoutID: \.maxIdleTimeout
                case initialMaxDataID: \.initialMaxData
                case initialMaxStreamDataBidiLocalID: \.initialMaxStreamDataBidiLocal
                case initialMaxStreamDataBidiRemoteID: \.initialMaxStreamDataBidiRemote
                case initialMaxStreamDataUniID: \.initialMaxStreamDataUni
                case initialMaxStreamsBidiID: \.initialMaxStreamsBidi
                case initialMaxStreamsUniID: \.initialMaxStreamsUni
                case maxDatagramFrameSizeID: \.maxDatagramFrameSize
                case maxRecordSizeID: \.maxRecordSize
                default: nil
                }
            guard let keyPath else { continue }
            guard let (decoded, end) = Varint.decode(value, at: 0), end == value.count else {
                throw error("malformed transport parameter 0x\(String(id, radix: 16))")
            }
            parameters[keyPath: keyPath] = decoded
        }
        guard parameters.maxRecordSize >= defaultMaxRecordSize else {
            throw error("max_record_size \(parameters.maxRecordSize) is below \(defaultMaxRecordSize)")
        }
        guard parameters.initialMaxStreamsBidi <= maxStreamCount else {
            throw error("initial_max_streams_bidi exceeds 2^60")
        }
        guard parameters.initialMaxStreamsUni <= maxStreamCount else {
            throw error("initial_max_streams_uni exceeds 2^60")
        }
        return parameters
    }

    /// The transport parameters of a client: a stream's receive window holds one frame and its
    /// header, the connection's has room for 64 of those up to 16 MiB, and the server may open no
    /// streams.
    static func client(maxFrameSize: Int, idleTimeout: Duration) -> Parameters {
        let (seconds, attoseconds) = idleTimeout.components
        return Parameters(
            maxIdleTimeout: UInt64(max(0, seconds)) * 1000 + UInt64(max(0, attoseconds) / 1_000_000_000_000_000),
            initialMaxData: UInt64(ReceiveWindows.connection(maxFrameSize: maxFrameSize)),
            initialMaxStreamDataBidiLocal: UInt64(ReceiveWindows.stream(maxFrameSize: maxFrameSize)),
            maxRecordSize: UInt64(recordSize)
        )
    }
}
