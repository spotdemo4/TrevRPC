// Compressed messages: configuration, per-connection negotiation, and each call's choices.
//
// - Dictionaries (`Compression`, `CompressionDictionary`) are negotiated per connection: calls query
//   them until the connection's first answer, which is its shared set (`ConnectionCompression`).
// - Compression without a dictionary is the dictionary with ID 0, on methods whose schema sets
//   `COMPRESSION_MESSAGE` or `COMPRESSION_STREAM`, for messages of 256 bytes or more.
// - Stream compression compresses each streamed direction of a `COMPRESSION_STREAM` method with one
//   context, from its third message, within the channel's memory budget (`StreamBudget`). Requests
//   are compressed optimistically, before the server's answer, unless the server refused an
//   optimistic call on the connection and no call has been answered since.
// - Field compression encodes the messages of those directions field by field against the direction's
//   earlier messages (`FieldEncoder`, `FieldDecoder`), within the same budget, and needs no zstd
//   context: ZSTD_FIELD_MESSAGE adds one where it pays. It is offered with the stream compression and
//   never optimistic: requests are field-compressed once the server's answer says it decodes them.
//   `ChannelOptions.fieldCompression` turns it off.
//
// `CallCompression` makes one call's choices: the REQUEST's negotiation fields, each request
// message's frame, the decoding of response messages, and the copies an optimistic call keeps.
// See wiki/Protocol-and-Wire-Format.md, Compressed Messages, and wiki/Compression.md.

import SwiftProtobuf
import Synchronization

/// Messages compress without a dictionary from this size.
let plainMinSize = 256

/// A direction's compressing context starts with its third message, so short streams cost nothing.
let streamStart = 3

/// The budget a compressing context reserves: libzstd's estimate at a 64 KiB window.
let encoderCost = 585 * 1024

/// The budget a decompressing context reserves.
let decoderCost = 350 * 1024

/// The budget a call reserves for decoding field-compressed messages: what a `FieldDecoder` can hold.
let fieldDecoderCost = fieldDecoderMemory

/// The most request bytes an optimistic call keeps until the server's answer.
let maxOptimisticCopies = 1024 * 1024

/// The default memory budget of a channel's stream compression.
public let defaultStreamCompressionMemory = 64 * 1024 * 1024

/// A zstd dictionary, as `zstd --train` writes them, and the protobuf message types it compresses,
/// by full name. One without message types is offered and accepted, but this client compresses
/// nothing with it.
public struct CompressionDictionary: Sendable {
    public var data: [UInt8]
    public var messages: [String]

    public init(_ data: [UInt8], messages: [String] = []) {
        self.data = data
        self.messages = messages
    }
}

/// A channel's compression settings: dictionaries and the zstd level.
///
/// Compression without a dictionary and stream compression need no settings: a channel without
/// any uses them, at level 1, on the methods whose schema allows them.
public final class Compression: Sendable {
    /// The zstd level of every message the channel compresses; 1 by default. A level of 0 means 1, as
    /// in the other runtimes, not libzstd's default of 3.
    public let level: Int32
    let byID: [UInt32: LoadedDictionary]
    let byType: [String: LoadedDictionary]
    /// What a call that would compress asks the server about: no dictionary, then each dictionary.
    let query: [DictionaryInfo]

    /// Loads `dictionaries`, to compress at `level`, where 0 means 1. Throws `INVALID_ARGUMENT` for an
    /// invalid dictionary, an ID used twice, a message type in two dictionaries, or a level outside
    /// libzstd's range.
    public init(dictionaries: [CompressionDictionary] = [], level: Int = 1) throws(RPCError) {
        guard var level = Int32(exactly: level), compressionLevels.contains(level) else {
            throw RPCError(.invalidArgument, "zstd level \(level) is outside \(compressionLevels)")
        }
        if level == 0 { level = 1 }
        self.level = level
        var byID: [UInt32: LoadedDictionary] = [:]
        var byType: [String: LoadedDictionary] = [:]
        var query = [DictionaryInfo(id: 0)]
        for dictionary in dictionaries {
            let loaded = try LoadedDictionary(dictionary.data, level: level)
            guard byID[loaded.id] == nil else {
                throw RPCError(.invalidArgument, "compression dictionaries share ID \(loaded.id)")
            }
            byID[loaded.id] = loaded
            query.append(DictionaryInfo(id: loaded.id, fingerprint: loaded.fingerprint))
            for message in dictionary.messages {
                guard byType[message] == nil else {
                    throw RPCError(.invalidArgument, "message type \(message) is in two compression dictionaries")
                }
                byType[message] = loaded
            }
        }
        self.byID = byID
        self.byType = byType
        self.query = query
    }

    /// No dictionaries, at level 1.
    static let standard = try! Compression()
}

/// The memory a channel's calls may hold for stream compression: contexts, the state of field
/// compression, and the copies of optimistic calls.
final class StreamBudget: Sendable {
    let limit: Int
    private let used = Mutex(0)

    init(limit: Int) {
        self.limit = limit
    }

    var inUse: Int { used.withLock { $0 } }

    func reserve(_ size: Int) -> Bool {
        used.withLock { used in
            guard used + size <= limit else { return false }
            used += size
            return true
        }
    }

    /// Whether `size` would fit now, without reserving it.
    func fits(_ size: Int) -> Bool {
        used.withLock { $0 + size <= limit }
    }

    func release(_ size: Int) {
        used.withLock { $0 -= size }
    }
}

/// What a connection has negotiated.
final class ConnectionCompression: Sendable {
    private struct State {
        var shared: AcceptedDictionaries?
        var pessimistic = false
    }

    private let state = Mutex(State())

    /// The dictionaries the server confirmed, with 0 for compression without one; `nil` until a call
    /// that queried them is answered.
    var shared: AcceptedDictionaries? {
        state.withLock { $0.shared }
    }

    /// Records the first answer to a query; later ones change nothing.
    func share(_ shared: AcceptedDictionaries) -> AcceptedDictionaries {
        state.withLock { state in
            if let existing = state.shared { return existing }
            state.shared = shared
            return shared
        }
    }

    /// Whether the server refused an optimistic call, and no call has been answered with stream
    /// compression since: calls wait for the answer before stream-compressing requests.
    var pessimistic: Bool {
        get { state.withLock { $0.pessimistic } }
        set { state.withLock { $0.pessimistic = newValue } }
    }
}

/// What compression needs to know of a method: from its descriptor.
struct CompressionTraits: Sendable {
    var kind: MethodKind
    var compression: MethodCompression = .unspecified
    var requestType = ""
    var responseType = ""
    var requestRedacted = false
    var responseRedacted = false
    var requestDelivery: Delivery = .reliable
    var responseDelivery: Delivery = .reliable

    init(kind: MethodKind) {
        self.kind = kind
    }

    init<Request, Response>(_ method: MethodDescriptor<Request, Response>) {
        kind = method.kind
        compression = method.compression
        requestType = Request.protoMessageName
        responseType = Response.protoMessageName
        requestRedacted = method.requestRedacted
        responseRedacted = method.responseRedacted
        requestDelivery = method.requestDelivery
        responseDelivery = method.responseDelivery
    }
}

/// What `CallCompression.prepare` makes of a request message.
enum PreparedRequest {
    /// The frame to write; `kept` when the call keeps the message for a replay.
    case frame([UInt8], kept: Bool)
    /// The call was replayed since the caller looked at its stream: look again.
    case stale
    /// An undecided optimistic call has no room to keep the message: wait for the answer.
    case wait
}

/// The compression of one call on one connection.
final class CallCompression: Sendable {
    private struct State {
        var accept: AcceptedDictionaries
        var streamCompression: StreamCompressionMode
        var requestStreamAllowed: Bool
        var requestsEnabled = false
        /// The request direction's field compression, and whether the server's answer enabled it.
        var fieldSender: FieldSender?
        var fieldRequestsEnabled = false
        /// The response direction's, once its first message came; `fieldDecoderReserved` is whether
        /// the call holds the budget for it.
        var fieldDecoder: FieldDecoder?
        var fieldDecoderReserved = false
        var stopped = false
        var sent = 0
        var encoder: StreamCompressor?
        var encoderReserved = false
        var decoderReserved: Bool
        var decoder: StreamDecompressor?
        var kept: [[UInt8]] = []
        var copies = 0
        var settled: Bool
        var generation = 0
        var closed = false
    }

    private let config: Compression
    let connection: ConnectionCompression
    private let budget: StreamBudget?
    private let plainRequests: Bool
    private let responseStream: Bool
    /// `RpcRequest.field_compression`: whether the call offers field compression, and decodes the
    /// field-compressed responses its method streams.
    let fieldCompression: Bool
    private let requestDictionary: LoadedDictionary?
    private let queried: Bool
    /// `RpcRequest.dictionary_query`.
    let dictionaryQuery: [DictionaryInfo]
    private let state: Mutex<State>

    /// `fields` is whether the channel offers field compression, and `maxFrameSize` the largest
    /// payload the server may be sent.
    init(
        config: Compression, connection: ConnectionCompression, budget: StreamBudget?, traits: CompressionTraits,
        flow: Bool = false, fields: Bool = true, maxFrameSize: Int = defaultMaxFrameSize
    ) {
        self.config = config
        self.connection = connection
        self.budget = budget
        let allowsPlain = traits.compression != .unspecified
        let streams = traits.compression == .stream
        plainRequests = allowsPlain && !traits.requestRedacted
        let plainResponses = allowsPlain && !traits.responseRedacted
        let shared = connection.shared

        // The dictionaries to ask about, until the connection has an answer.
        var query: [DictionaryInfo] = []
        if shared == nil && (!config.byID.isEmpty || plainRequests) {
            query = config.query
        }
        dictionaryQuery = query
        queried = !query.isEmpty

        // Responses may use the response type's dictionary, unless the answer left it out, and no
        // dictionary where the method allows it.
        var accept: AcceptedDictionaries = [:]
        if let dictionary = config.byType[traits.responseType], shared == nil || shared?[dictionary.id] != nil {
            accept[dictionary.id] = .dictionary(dictionary)
        }
        if plainResponses {
            accept[0] = .plain
        }
        requestDictionary = config.byType[traits.requestType]

        // Stream compression, of the directions that stream and are delivered reliably: the messages
        // of droppable and unreliable directions never use the call's context.
        let allowed = streams && budget != nil
        var requestStreamAllowed =
            allowed && traits.kind.streamsRequests && traits.requestDelivery == .reliable && !traits.requestRedacted
        var responseStreamAllowed =
            allowed && traits.kind.streamsResponses && traits.responseDelivery == .reliable
            && !traits.responseRedacted
        var decoderReserved = false
        var mode = StreamCompressionMode.none
        if requestStreamAllowed || responseStreamAllowed, let budget {
            if responseStreamAllowed && !budget.reserve(decoderCost) {
                // Without room to decode responses, the call offers nothing.
                requestStreamAllowed = false
                responseStreamAllowed = false
            } else {
                decoderReserved = responseStreamAllowed
                mode = .enabled
            }
        }
        responseStream = responseStreamAllowed

        // Field compression, along with the stream compression: the offer says the client decodes
        // field-compressed responses, so a call whose responses stream offers it only with room for
        // a decoder, which only a direction this side stream-compresses has. Without room for the
        // decoder the call offers none, in either direction.
        var offersFields = fields && mode != .none && (responseStreamAllowed || !traits.kind.streamsResponses)
        var fieldDecoderReserved = false
        if offersFields, responseStreamAllowed, let budget {
            fieldDecoderReserved = budget.reserve(fieldDecoderCost)
            offersFields = fieldDecoderReserved
        }
        var fieldSender: FieldSender?
        if offersFields, requestStreamAllowed, let budget {
            fieldSender = FieldSender(budget: budget, maxFrame: maxFrameSize)
            if fieldSender == nil && !responseStreamAllowed { offersFields = false }
        }
        fieldCompression = offersFields

        // Optimistic: stream-compress requests from the start, when the budget has room for a
        // compressing context and the server has not refused optimism on the connection. A call with
        // a flow is not: its replay would need a flow of its own.
        let optimistic =
            requestStreamAllowed && !flow && !connection.pessimistic && (budget?.fits(encoderCost) ?? false)
        if optimistic {
            mode = .optimistic
        }
        state = Mutex(
            State(
                accept: accept, streamCompression: mode, requestStreamAllowed: requestStreamAllowed,
                requestsEnabled: optimistic, fieldSender: fieldSender, fieldDecoderReserved: fieldDecoderReserved,
                decoderReserved: decoderReserved, settled: !optimistic))
    }

    /// `RpcRequest.accept_dictionaries`, sorted.
    var acceptDictionaries: [UInt32] {
        state.withLock { $0.accept.keys.sorted() }
    }

    /// `RpcRequest.stream_compression`: `ENABLED` again once a refused call is replayed.
    var streamCompression: StreamCompressionMode {
        state.withLock { $0.streamCompression }
    }

    /// Whether an optimistic call has been accepted or refused, or ended; always true otherwise.
    var settled: Bool {
        state.withLock { $0.settled }
    }

    /// Counts replays.
    var generation: Int {
        state.withLock { $0.generation }
    }

    // MARK: Requests

    /// A request message's frame, for a caller that looked at the call's stream in `generation`:
    /// stream-compressed once the direction's context runs, compressed with the shared dictionary of
    /// its type or, from 256 bytes, without one where that is shared and allowed, when that makes it
    /// shorter, and a MESSAGE otherwise. An undecided optimistic call keeps the message first.
    func prepare(_ payload: [UInt8], generation: Int) -> PreparedRequest {
        state.withLock { state in
            guard state.generation == generation else { return .stale }
            var kept = false
            if !state.settled {
                guard keep(payload, &state) else { return .wait }
                kept = true
            }
            return .frame(encode(payload, &state), kept: kept)
        }
    }

    /// A request message's frame outside a stream: the single message of a unary or
    /// server-streaming call.
    func encodeMessage(_ payload: [UInt8]) -> [UInt8] {
        let shared = connection.shared
        return state.withLock { state in
            state.sent += 1
            return encodeMessage(payload, shared: shared)
        }
    }

    private func encode(_ payload: [UInt8], _ state: inout State) -> [UInt8] {
        state.sent += 1
        if state.fieldRequestsEnabled, !state.closed, let sender = state.fieldSender,
            let frame = encodeFields(payload, sender, &state)
        {
            return frame
        }
        startEncoderIfDue(&state)
        if let encoder = state.encoder {
            return encodeFrame(.zstdStreamMessage, encoder.compress(payload))
        }
        return encodeMessage(payload, shared: connection.shared)
    }

    /// A request message's field-compressed frame: a ZSTD_FIELD_MESSAGE while the direction's zstd
    /// context runs and pays, else a FIELD_MESSAGE. `nil`, changing nothing, when the field encoder
    /// declines the message; the caller then sends it another way.
    private func encodeFields(_ payload: [UInt8], _ sender: FieldSender, _ state: inout State) -> [UInt8]? {
        guard let fields = sender.encode(payload) else { return nil }
        if sender.gate.compress() {
            startEncoderIfDue(&state)
            if let encoder = state.encoder {
                let compressed = encoder.compress(fields)
                sender.gate.record(plain: fields.count, compressed: compressed.count)
                return encodeFrame(.zstdFieldMessage, compressed)
            }
        }
        return encodeFrame(.fieldMessage, fields)
    }

    /// Starts the direction's zstd context if the message just counted is the first it compresses
    /// with one.
    private func startEncoderIfDue(_ state: inout State) {
        if state.requestsEnabled && !state.stopped && !state.closed && state.encoder == nil
            && state.sent >= streamStart
        {
            startEncoder(&state)
        }
    }

    private func encodeMessage(_ payload: [UInt8], shared: AcceptedDictionaries?) -> [UInt8] {
        if let shared {
            var choice: DictionaryChoice?
            if let dictionary = requestDictionary, shared[dictionary.id] != nil {
                choice = .dictionary(dictionary)
            } else if plainRequests && shared[0] != nil && payload.count >= plainMinSize {
                choice = .plain
            }
            if let choice, let compressed = compressMessage(payload, choice, level: config.level) {
                return encodeFrame(.zstdMessage, compressed)
            }
        }
        return encodeFrame(.message, payload)
    }

    private func startEncoder(_ state: inout State) {
        guard let budget, budget.reserve(encoderCost) else {
            // No room: the direction stays per-message for the rest of the call.
            state.stopped = true
            return
        }
        state.encoderReserved = true
        var seed: LoadedDictionary?
        if let dictionary = requestDictionary, connection.shared?[dictionary.id] != nil {
            seed = dictionary
        }
        state.encoder = StreamCompressor(dictionary: seed, level: config.level)
    }

    // MARK: Optimistic copies

    /// Keeps a request of an undecided optimistic call for its replay; false when the call's cap or
    /// the budget has no room.
    private func keep(_ payload: [UInt8], _ state: inout State) -> Bool {
        guard state.copies + payload.count <= maxOptimisticCopies, let budget, budget.reserve(payload.count) else {
            return false
        }
        state.copies += payload.count
        state.kept.append(payload)
        return true
    }

    /// The optimistic call was accepted: its copies go.
    func settle() {
        state.withLock { state in
            state.settled = true
            releaseCopies(&state)
        }
    }

    /// The server refused the optimistic call: the connection stops being optimistic, and this
    /// returns the replay's REQUEST mode and its kept requests as frames, sent per message. The
    /// replay waits for its answer before stream-compressing.
    func refused() -> [UInt8] {
        connection.pessimistic = true
        let shared = connection.shared
        return state.withLock { state in
            let kept = state.kept
            releaseCopies(&state)
            state.settled = true
            state.generation += 1
            state.streamCompression = .enabled
            closeEncoder(&state)
            state.requestsEnabled = false
            state.stopped = false
            state.sent = kept.count
            state.decoder = nil
            // The replay offers field compression again, from empty state in both directions.
            state.fieldRequestsEnabled = false
            state.fieldSender?.reset()
            state.fieldDecoder = nil
            var frames: [UInt8] = []
            for payload in kept {
                frames.append(contentsOf: encodeMessage(payload, shared: shared))
            }
            return frames
        }
    }

    private func releaseCopies(_ state: inout State) {
        if state.copies > 0 {
            budget?.release(state.copies)
        }
        state.copies = 0
        state.kept = []
    }

    // MARK: Responses

    /// Takes the call's ANSWER: the connection's shared dictionaries, when the call queried them,
    /// and whether requests may be stream-compressed or field-compressed.
    func learn(_ answer: RpcAnswer) {
        var learned: AcceptedDictionaries?
        if queried && connection.shared == nil {
            var shared: AcceptedDictionaries = [:]
            for info in answer.dictionaries {
                if info.id == 0 {
                    if info.fingerprint.isEmpty { shared[0] = .plain }
                    continue
                }
                if let dictionary = config.byID[info.id], dictionary.fingerprint == info.fingerprint {
                    shared[info.id] = .dictionary(dictionary)
                }
            }
            learned = connection.share(shared)
        }
        let enables = state.withLock { state -> Bool in
            if let learned {
                // Dictionaries the answer left out are not shared.
                state.accept = state.accept.filter { id, _ in id == 0 || learned[id] != nil }
            }
            // Field-compressed requests are never optimistic: they start once the answer says so.
            if answer.fieldCompression && state.fieldSender != nil {
                state.fieldRequestsEnabled = true
            }
            if answer.streamCompression && state.requestStreamAllowed {
                state.requestsEnabled = true
                return true
            }
            return false
        }
        if enables {
            connection.pessimistic = false
        }
    }

    /// A response message's payload, decompressed. Throws `INTERNAL` for one that cannot be
    /// accepted, and `RESOURCE_EXHAUSTED` for one larger than the limit.
    func decode(_ frame: Frame, maxSize: Int) throws(RPCError) -> [UInt8] {
        do throws(CompressionError) {
            switch frame.type {
            case .zstdMessage:
                let accept = state.withLock { $0.accept }
                guard !accept.isEmpty else { throw .invalid("compressed message on a call accepting none") }
                return try decompressMessage(frame.payload, accepted: accept, maxSize: maxSize)
            case .zstdStreamMessage:
                guard responseStream else {
                    throw .invalid("stream-compressed message on a call that did not enable it")
                }
                return try state.withLock { state throws(CompressionError) -> [UInt8] in
                    let decoder = state.decoder ?? StreamDecompressor()
                    state.decoder = decoder
                    return try decoder.decompress(frame.payload, accepted: state.accept, maxSize: maxSize)
                }
            case .fieldMessage:
                return try state.withLock { state throws(CompressionError) -> [UInt8] in
                    try decodeFields(frame.payload, &state, maxSize: maxSize)
                }
            case .zstdFieldMessage:
                guard responseStream else {
                    throw .invalid("stream-compressed message on a call that did not enable it")
                }
                return try state.withLock { state throws(CompressionError) -> [UInt8] in
                    let decoder = state.decoder ?? StreamDecompressor()
                    state.decoder = decoder
                    let fields = try decoder.decompress(frame.payload, accepted: state.accept, maxSize: maxSize)
                    return try decodeFields(fields, &state, maxSize: maxSize)
                }
            default:
                return frame.payload
            }
        } catch {
            throw RPCError(
                error.kind == .tooLarge ? .resourceExhausted : .internal, "response message: \(error.reason)")
        }
    }

    /// Decodes a FIELD_MESSAGE payload of the response direction, which takes them only if the call
    /// reserved memory for their state when it offered field compression.
    private func decodeFields(_ payload: [UInt8], _ state: inout State, maxSize: Int) throws(CompressionError)
        -> [UInt8]
    {
        guard state.fieldDecoderReserved else {
            throw .invalid("field-compressed message on a call that did not enable it")
        }
        let decoder = state.fieldDecoder ?? FieldDecoder()
        state.fieldDecoder = decoder
        do throws(FieldError) {
            return try decoder.decode(payload, maxSize: maxSize)
        } catch {
            throw CompressionError(kind: error == .tooLarge ? .tooLarge : .invalid, reason: error.reason)
        }
    }

    // MARK: Ending

    /// Releases what the call holds of the budget; later requests go per message.
    func close() {
        state.withLock { state in
            state.closed = true
            state.settled = true
            releaseCopies(&state)
            closeEncoder(&state)
            if state.decoderReserved {
                budget?.release(decoderCost)
                state.decoderReserved = false
            }
            state.decoder = nil
            if state.fieldDecoderReserved {
                budget?.release(fieldDecoderCost)
                state.fieldDecoderReserved = false
            }
            state.fieldDecoder = nil
            state.fieldSender?.release()
            state.fieldSender = nil
        }
    }

    private func closeEncoder(_ state: inout State) {
        if state.encoderReserved {
            budget?.release(encoderCost)
        }
        state.encoderReserved = false
        state.encoder = nil
    }
}

/// Whether the first frame of an optimistic call's response refuses it.
func refusesOptimisticCall(_ frame: Frame) -> Bool {
    guard frame.type == .status else { return false }
    return (try? RpcStatus.decode(frame.payload).refusedStreamCompression) ?? false
}

/// An optimistic call's response starts with a STATUS, or an ANSWER accepting it.
func checkOptimisticAnswer(_ frame: Frame) throws(RPCError) {
    switch frame.type {
    case .status:
        return
    case .answer:
        if (try? RpcAnswer.decode(frame.payload).streamCompression) == true { return }
    default:
        break
    }
    throw RPCError(
        .internal,
        "response to an optimistic call started with a frame of type \(frame.type.rawValue), not an ANSWER accepting it"
    )
}
