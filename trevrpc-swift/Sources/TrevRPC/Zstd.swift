// The zstd codecs of compressed messages: dictionaries, ZSTD_MESSAGE payloads, and the contexts of
// stream compression (ZSTD_STREAM_MESSAGE payloads), on libzstd's stable API.
//
// TrevRPC's zstd frames are magicless (`ZSTD_f_zstd1_magicless`): standard frames without their
// 4-byte Magic_Number. Selecting that format takes libzstd's experimental API, so the magic number
// is cut from what libzstd writes and put back in front of what it reads; frame headers are
// validated here before libzstd sees them. See wiki/Protocol-and-Wire-Format.md, Compressed Messages.

import Synchronization
import libzstd

private let magic: [UInt8] = [0x28, 0xb5, 0x2f, 0xfd]
private let dictionaryMagic: [UInt8] = [0x37, 0xa4, 0x30, 0xec]

/// Every stream frame's window is at most 64 KiB.
let streamWindowLog: Int32 = 16

/// A stream frame ends with the message that brings it to this many bytes of messages, before
/// libzstd's 64 KiB streaming buffer wraps and matching costs a quarter more CPU.
let streamFrameLimit = 60 * 1024

/// A compressed payload that cannot be accepted: invalid, or declaring a message over the limit. The
/// call maps it to the status code of its direction.
struct CompressionError: Error, Hashable {
    enum Kind: Hashable {
        case invalid
        case tooLarge
    }

    var kind: Kind
    var reason: String

    static func invalid(_ reason: String) -> CompressionError {
        CompressionError(kind: .invalid, reason: reason)
    }
}

private func zstdError(_ result: Int) -> String? {
    guard ZSTD_isError(result) != 0 else { return nil }
    return String(cString: ZSTD_getErrorName(result))
}

// MARK: Dictionaries

/// A validated dictionary: its ID, its fingerprint, and libzstd's prepared forms of it, which any
/// number of contexts may use at once.
final class LoadedDictionary: @unchecked Sendable {
    let id: UInt32
    /// The first 8 bytes of the dictionary's SHA-256 digest.
    let fingerprint: [UInt8]
    let data: [UInt8]
    private let ddict: OpaquePointer
    private let cdict: OpaquePointer

    /// Validates a zstd-format dictionary, as `zstd --train` writes them, for compressing at
    /// `level`. Raw-content dictionaries have no ID and are refused.
    init(_ data: [UInt8], level: Int32) throws(RPCError) {
        guard data.starts(with: dictionaryMagic) else {
            throw RPCError(.invalidArgument, "not a zstd-format dictionary: raw-content dictionaries have no ID")
        }
        let id = data.withUnsafeBytes { ZSTD_getDictID_fromDict($0.baseAddress, $0.count) }
        guard id != 0 else {
            throw RPCError(.invalidArgument, "a dictionary's ID must not be 0")
        }
        let ddict = data.withUnsafeBytes { ZSTD_createDDict($0.baseAddress, $0.count) }
        let cdict = data.withUnsafeBytes { ZSTD_createCDict($0.baseAddress, $0.count, level) }
        guard let ddict, let cdict else {
            ZSTD_freeDDict(ddict)
            ZSTD_freeCDict(cdict)
            throw RPCError(.invalidArgument, "invalid zstd dictionary \(id)")
        }
        self.id = id
        self.data = data
        self.ddict = ddict
        self.cdict = cdict
        fingerprint = Array(SHA256.hash(data).prefix(8))
    }

    deinit {
        ZSTD_freeDDict(ddict)
        ZSTD_freeCDict(cdict)
    }

    fileprivate var decompressionDictionary: OpaquePointer { ddict }
    fileprivate var compressionDictionary: OpaquePointer { cdict }
}

/// What a dictionary ID names on a direction: a dictionary, or no dictionary (ID 0).
enum DictionaryChoice: Sendable {
    case plain
    case dictionary(LoadedDictionary)

    var id: UInt32 {
        switch self {
        case .plain: 0
        case .dictionary(let dictionary): dictionary.id
        }
    }
}

/// The dictionaries a receiver accepts in a direction, by ID, with 0 for no dictionary.
typealias AcceptedDictionaries = [UInt32: DictionaryChoice]

// MARK: Contexts

/// A libzstd compression context, freed with its owner.
private final class CompressionContext: @unchecked Sendable {
    let pointer: OpaquePointer

    init() {
        pointer = ZSTD_createCCtx()!
    }

    deinit {
        ZSTD_freeCCtx(pointer)
    }
}

/// A libzstd decompression context, freed with its owner.
private final class DecompressionContext: @unchecked Sendable {
    let pointer: OpaquePointer

    init() {
        pointer = ZSTD_createDCtx()!
    }

    deinit {
        ZSTD_freeDCtx(pointer)
    }
}

/// Idle contexts for one-shot messages, which concurrent calls take and give back, so that a message
/// costs no allocation of a context. The one-shot functions they serve ignore a context's sticky
/// parameters, so any idle context serves any message.
private final class ContextPool<Context: AnyObject & Sendable>: Sendable {
    private let idle = Mutex<[Context]>([])
    private let make: @Sendable () -> Context
    private static var maxIdle: Int { 8 }

    init(_ make: @escaping @Sendable () -> Context) {
        self.make = make
    }

    func with<T>(_ body: (Context) throws(CompressionError) -> T) throws(CompressionError) -> T {
        let context = idle.withLock { $0.popLast() } ?? make()
        defer {
            idle.withLock { idle in
                if idle.count < Self.maxIdle { idle.append(context) }
            }
        }
        return try body(context)
    }
}

private let compressionContexts = ContextPool { CompressionContext() }
private let decompressionContexts = ContextPool { DecompressionContext() }

// MARK: Frame headers

/// A magicless frame header (RFC 8878 section 3.1.1.1).
struct FrameHeader: Hashable {
    /// The header's length in bytes.
    var size: Int
    var singleSegment: Bool
    var checksum: Bool
    /// The window size in bytes, when the header has a Window_Descriptor.
    var window: UInt64?
    var dictionaryID: UInt32
    var contentSize: UInt64?

    private static let dictionaryIDSizes = [0, 1, 2, 4]
    private static let contentSizeSizes = [0, 2, 4, 8]

    /// Parses the frame header at the start of `data`.
    init<C: RandomAccessCollection>(_ data: C) throws(CompressionError) where C.Element == UInt8, C.Index == Int {
        let start = data.startIndex
        guard data.count > 0 else { throw .invalid("missing frame header") }
        let descriptor = data[start]
        let contentFlag = Int(descriptor >> 6)
        singleSegment = descriptor & 0x20 != 0
        checksum = descriptor & 0x04 != 0
        guard descriptor & 0x08 == 0 else { throw .invalid("frame header with its reserved bit set") }
        var position = start + 1
        window = nil
        if !singleSegment {
            guard position < data.endIndex else { throw .invalid("truncated frame header") }
            let exponent = UInt64(data[position] >> 3)
            let mantissa = UInt64(data[position] & 0x07)
            let base = UInt64(1) << (10 + exponent)
            window = base + (base >> 3) * mantissa
            position += 1
        }
        let idSize = Self.dictionaryIDSizes[Int(descriptor & 0x03)]
        var contentSizeSize = Self.contentSizeSizes[contentFlag]
        if contentFlag == 0 && singleSegment {
            contentSizeSize = 1
        }
        let end = position + idSize + contentSizeSize
        guard end <= data.endIndex else { throw .invalid("truncated frame header") }
        func little(_ from: Int, _ count: Int) -> UInt64 {
            var value: UInt64 = 0
            for i in 0..<count {
                value |= UInt64(data[from + i]) << (8 * UInt64(i))
            }
            return value
        }
        dictionaryID = UInt32(little(position, idSize))
        position += idSize
        contentSize = nil
        if contentSizeSize > 0 {
            contentSize = little(position, contentSizeSize) + (contentSizeSize == 2 ? 256 : 0)
        }
        size = end - start
    }
}

// MARK: ZSTD_MESSAGE

/// Compresses a ZSTD_MESSAGE payload with `choice`'s dictionary, or none, at `level`; `nil` when it
/// would not be shorter than the message.
func compressMessage(_ message: [UInt8], _ choice: DictionaryChoice, level: Int32) -> [UInt8]? {
    let capacity = ZSTD_compressBound(message.count)
    let frame = try? compressionContexts.with { context throws(CompressionError) -> [UInt8] in
        let frame = [UInt8](unsafeUninitializedCapacity: capacity) { buffer, count in
            let written = message.withUnsafeBytes { source in
                // The whole message in one call: libzstd writes its content size into the header.
                switch choice {
                case .plain:
                    ZSTD_compressCCtx(
                        context.pointer, buffer.baseAddress, capacity, source.baseAddress, source.count, level)
                case .dictionary(let dictionary):
                    ZSTD_compress_usingCDict(
                        context.pointer, buffer.baseAddress, capacity, source.baseAddress, source.count,
                        dictionary.compressionDictionary)
                }
            }
            count = ZSTD_isError(written) != 0 ? 0 : written
        }
        guard frame.count > magic.count else { throw .invalid("zstd failed to compress a message") }
        return frame
    }
    guard let frame, frame.count - magic.count < message.count else { return nil }
    return Array(frame[magic.count...])
}

/// Decompresses a ZSTD_MESSAGE payload: exactly one magicless frame that declares its content size,
/// with a dictionary in `accepted`.
func decompressMessage(_ payload: [UInt8], accepted: AcceptedDictionaries, maxSize: Int) throws(CompressionError)
    -> [UInt8]
{
    let header = try FrameHeader(payload)
    guard let contentSize = header.contentSize else {
        throw .invalid("compressed message without Frame_Content_Size")
    }
    guard contentSize <= UInt64(maxSize) else {
        throw CompressionError(
            kind: .tooLarge, reason: "compressed message of \(contentSize) bytes exceeds the \(maxSize)-byte limit")
    }
    guard let choice = accepted[header.dictionaryID] else {
        throw .invalid("compressed message with dictionary \(header.dictionaryID), not accepted")
    }
    let frame = magic + payload
    let size = Int(contentSize)
    return try decompressionContexts.with { context throws(CompressionError) -> [UInt8] in
        try frame.withUnsafeBytes { source -> Result<[UInt8], CompressionError> in
            // Exactly one frame, with nothing after it.
            let frameSize = ZSTD_findFrameCompressedSize(source.baseAddress, source.count)
            if let error = zstdError(frameSize) {
                return .failure(.invalid("compressed message is not one zstd frame: \(error)"))
            }
            guard frameSize == source.count else {
                return .failure(.invalid("bytes after a compressed message's frame"))
            }
            var failure: String?
            let message = [UInt8](unsafeUninitializedCapacity: size) { buffer, count in
                let written =
                    switch choice {
                    case .plain:
                        ZSTD_decompressDCtx(context.pointer, buffer.baseAddress, size, source.baseAddress, source.count)
                    case .dictionary(let dictionary):
                        ZSTD_decompress_usingDDict(
                            context.pointer, buffer.baseAddress, size, source.baseAddress, source.count,
                            dictionary.decompressionDictionary)
                    }
                if let error = zstdError(written) {
                    failure = "compressed message does not decompress: \(error)"
                    count = 0
                } else if written != size {
                    failure = "compressed message does not match its Frame_Content_Size"
                    count = 0
                } else {
                    count = written
                }
            }
            if let failure { return .failure(.invalid(failure)) }
            return .success(message)
        }.get()
    }
}

// MARK: ZSTD_STREAM_MESSAGE

/// The compressing context of one direction of a call.
final class StreamCompressor {
    private let context = CompressionContext()
    private var frameOpen = false
    private var inFrame = 0

    /// A context at `level` with a 64 KiB window, whose frames start from `dictionary`, if any.
    init(dictionary: LoadedDictionary?, level: Int32) {
        let pointer = context.pointer
        ZSTD_CCtx_setParameter(pointer, ZSTD_c_compressionLevel, level)
        ZSTD_CCtx_setParameter(pointer, ZSTD_c_windowLog, streamWindowLog)
        ZSTD_CCtx_setParameter(pointer, ZSTD_c_contentSizeFlag, 0)
        ZSTD_CCtx_setParameter(pointer, ZSTD_c_checksumFlag, 0)
        if let dictionary {
            // Loaded rather than referenced, so that the context's own parameters, the window
            // above all, hold for frames started from it.
            _ = dictionary.data.withUnsafeBytes { ZSTD_CCtx_loadDictionary(pointer, $0.baseAddress, $0.count) }
        }
    }

    /// The message's payload: its size, then its chunk. Every message ends a block, so that it can
    /// be decoded on arrival; the one that brings the frame to `streamFrameLimit` ends the frame,
    /// and the next starts another from the same dictionary.
    func compress(_ message: [UInt8]) -> [UInt8] {
        var payload = Varint.encode(UInt64(message.count))
        // libzstd writes nothing at all for an empty message.
        guard !message.isEmpty else { return payload }
        inFrame += message.count
        let end = inFrame >= streamFrameLimit
        var chunk: [UInt8] = []
        var output = [UInt8](repeating: 0, count: ZSTD_compressBound(message.count) + 32)
        message.withUnsafeBytes { source in
            var input = ZSTD_inBuffer(src: source.baseAddress, size: source.count, pos: 0)
            while true {
                let remaining = output.withUnsafeMutableBytes { buffer in
                    var out = ZSTD_outBuffer(dst: buffer.baseAddress, size: buffer.count, pos: 0)
                    let remaining = ZSTD_compressStream2(
                        context.pointer, &out, &input, end ? ZSTD_e_end : ZSTD_e_flush)
                    chunk.append(contentsOf: buffer[..<out.pos])
                    return remaining
                }
                // A context whose parameters libzstd took never fails to compress in memory.
                precondition(zstdError(remaining) == nil, "zstd stream compression failed")
                if remaining == 0 { break }
            }
        }
        if !frameOpen {
            chunk.removeFirst(magic.count)
            frameOpen = true
        }
        if end {
            frameOpen = false
            inFrame = 0
        }
        payload.append(contentsOf: chunk)
        return payload
    }
}

/// The decompressing context of one direction of a call. Its chunks, in order, are a sequence of
/// magicless frames: each chunk is whole blocks, after a frame header when it starts a frame. The
/// context cannot continue after an error.
final class StreamDecompressor {
    private let context = DecompressionContext()
    private var inFrame = false

    init() {
        ZSTD_DCtx_setParameter(context.pointer, ZSTD_d_windowLogMax, streamWindowLog)
    }

    func decompress(_ payload: [UInt8], accepted: AcceptedDictionaries, maxSize: Int) throws(CompressionError)
        -> [UInt8]
    {
        guard let (declared, start) = Varint.decode(payload, at: 0) else {
            throw .invalid("stream-compressed message without its size")
        }
        guard declared <= UInt64(maxSize) else {
            throw CompressionError(
                kind: .tooLarge,
                reason: "stream-compressed message of \(declared) bytes exceeds the \(maxSize)-byte limit")
        }
        let size = Int(declared)
        if start == payload.count {
            // An empty chunk is an empty message, whatever the frame state.
            guard size == 0 else { throw .invalid("empty chunk for a non-empty stream-compressed message") }
            return []
        }
        let chunk = payload[start...]
        let starts = !inFrame
        var blocks = chunk.startIndex
        var seed: LoadedDictionary?
        if starts {
            let header = try FrameHeader(chunk)
            if header.singleSegment || header.contentSize != nil {
                throw .invalid("stream frame with Single_Segment_flag or Frame_Content_Size")
            }
            if header.checksum {
                throw .invalid("stream frame with Content_Checksum_flag")
            }
            guard let window = header.window, window <= 1 << streamWindowLog else {
                throw .invalid("stream frame with a window above 64 KiB")
            }
            switch accepted[header.dictionaryID] {
            case nil: throw .invalid("stream frame from dictionary \(header.dictionaryID), not accepted")
            case .plain?: seed = nil
            case .dictionary(let dictionary)?: seed = dictionary
            }
            blocks += header.size
        }
        let ends = try walkBlocks(chunk, from: blocks)
        let pointer = context.pointer
        if starts {
            ZSTD_DCtx_reset(pointer, ZSTD_reset_session_only)
            ZSTD_DCtx_refDDict(pointer, seed?.decompressionDictionary)
        }
        let input = starts ? magic + chunk : Array(chunk)
        // libzstd holds back output that does not fit: room for one byte more catches a chunk that
        // holds more than its size.
        var output = [UInt8](repeating: 0, count: size + 1)
        var frameEnded = false
        var consumedAll = false
        let produced = try input.withUnsafeBytes { source -> Result<Int, CompressionError> in
            output.withUnsafeMutableBytes { buffer -> Result<Int, CompressionError> in
                var inBuffer = ZSTD_inBuffer(src: source.baseAddress, size: source.count, pos: 0)
                var outBuffer = ZSTD_outBuffer(dst: buffer.baseAddress, size: buffer.count, pos: 0)
                while true {
                    let (inBefore, outBefore) = (inBuffer.pos, outBuffer.pos)
                    let result = ZSTD_decompressStream(pointer, &outBuffer, &inBuffer)
                    if let error = zstdError(result) {
                        return .failure(.invalid("stream-compressed message does not decompress: \(error)"))
                    }
                    if result == 0 {
                        frameEnded = true
                        break
                    }
                    if outBuffer.pos == outBuffer.size { break }
                    if inBuffer.pos == inBefore && outBuffer.pos == outBefore { break }
                }
                consumedAll = inBuffer.pos == inBuffer.size
                return .success(outBuffer.pos)
            }
        }.get()
        guard produced == size else { throw .invalid("stream-compressed message does not match its size") }
        if ends {
            guard frameEnded && consumedAll else { throw .invalid("stream frame does not end with its last block") }
            inFrame = false
        } else {
            guard !frameEnded && consumedAll else {
                throw .invalid("stream-compressed message holds more than its size")
            }
            inFrame = true
        }
        output.removeLast()
        return output
    }
}

private let blockRLE: UInt32 = 1
private let blockReserved: UInt32 = 3

/// Checks that a chunk is whole blocks from `from`; returns whether it ends the frame.
private func walkBlocks(_ chunk: ArraySlice<UInt8>, from: Int) throws(CompressionError) -> Bool {
    var position = from
    let end = chunk.endIndex
    guard position < end else { throw .invalid("stream chunk without a block") }
    while position < end {
        guard end - position >= 3 else { throw .invalid("truncated block header in a stream chunk") }
        let header = UInt32(chunk[position]) | UInt32(chunk[position + 1]) << 8 | UInt32(chunk[position + 2]) << 16
        let last = header & 1 != 0
        let type = (header >> 1) & 3
        guard type != blockReserved else { throw .invalid("reserved block type in a stream chunk") }
        let length = type == blockRLE ? 1 : Int(header >> 3)
        position += 3 + length
        guard position <= end else { throw .invalid("truncated block in a stream chunk") }
        if last {
            guard position == end else { throw .invalid("bytes after the last block of a stream frame") }
            return true
        }
    }
    return false
}

/// libzstd's range of compression levels.
var compressionLevels: ClosedRange<Int32> { ZSTD_minCLevel()...ZSTD_maxCLevel() }
