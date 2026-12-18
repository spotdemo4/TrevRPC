// The zstd codecs and negotiation messages against testdata/zstd-golden-vectors.txt, and round
// trips through what this client writes.

import Testing

@testable import TrevRPC

/// The hex entries of testdata/zstd-golden-vectors.txt, from `TREVRPC_ZSTD_GOLDEN` or the checkout.
let zstdGolden = goldenBytes(goldenEntries("TREVRPC_ZSTD_GOLDEN", "zstd-golden-vectors.txt"))

/// The golden vectors' dictionary, d1.
let goldenDictionary = try! LoadedDictionary(zstdGolden["dict.d1.dictionary"]!, level: 1)

/// What a receiver holding only d1 accepts, with no dictionary too when `plain`.
func acceptD1(plain: Bool = false) -> AcceptedDictionaries {
    var accepted: AcceptedDictionaries = [1: .dictionary(goldenDictionary)]
    if plain { accepted[0] = .plain }
    return accepted
}

/// The names of the golden entries `<kind>.<name>.payload`.
func goldenNames(_ kind: String) -> [String] {
    zstdGolden.keys.filter { $0.hasPrefix(kind + ".") && $0.hasSuffix(".payload") }
        .map { String($0.dropFirst(kind.count + 1).dropLast(".payload".count)) }.sorted()
}

/// The error `body` throws, if any.
func compressionError(_ body: () throws(CompressionError) -> [UInt8]) -> CompressionError? {
    do {
        _ = try body()
        return nil
    } catch {
        return error
    }
}

@Suite struct DictionaryTests {
    @Test func theGoldenDictionaryHasItsIDAndFingerprint() {
        #expect(goldenDictionary.id == 1)
        #expect(goldenDictionary.fingerprint == zstdGolden["dict.d1.fingerprint"])
    }

    @Test func sha256MatchesFIPS180() {
        let abc = SHA256.hash(Array("abc".utf8))
        #expect(abc == hex("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"))
        let twoBlocks = SHA256.hash(Array("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq".utf8))
        #expect(twoBlocks == hex("248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"))
        #expect(SHA256.hash([]) == hex("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"))
    }

    @Test func compressionRefusesBadSettings() {
        let data = zstdGolden["dict.d1.dictionary"]!
        // A raw-content dictionary, without the zstd dictionary magic number.
        #expect(throws: RPCError.self) { try Compression(dictionaries: [CompressionDictionary([1, 2, 3, 4])]) }
        #expect(throws: RPCError.self) {
            try Compression(dictionaries: [CompressionDictionary(data), CompressionDictionary(data)])
        }
        #expect(throws: RPCError.self) { try Compression(level: 1000) }
        let ok = try? Compression(dictionaries: [CompressionDictionary(data, messages: ["a.B"])], level: 3)
        #expect(ok?.level == 3)
        #expect(ok?.query == [DictionaryInfo(id: 0), DictionaryInfo(id: 1, fingerprint: goldenDictionary.fingerprint)])
    }

    /// Level 0 means 1, as in the other runtimes, not libzstd's default of 3.
    @Test func level0CompressesAsLevel1() throws {
        let message = zstdGolden["ok.multi_segment.message"]!
        func payloads(_ level: Int) throws -> [[UInt8]?] {
            let config = try Compression(
                dictionaries: [CompressionDictionary(zstdGolden["dict.d1.dictionary"]!)], level: level)
            return [
                compressMessage(message, .plain, level: config.level),
                compressMessage(message, .dictionary(config.byID[1]!), level: config.level),
            ]
        }
        #expect(try Compression(level: 0).level == 1)
        #expect(try payloads(0) == payloads(1))
        // The message tells the two levels apart, with a dictionary and without.
        for (zero, three) in zip(try payloads(0), try payloads(3)) {
            #expect(zero != three)
        }
    }
}

@Suite struct MessageCodecTests {
    @Test func acceptsTheGoldenPayloads() throws {
        for name in goldenNames("ok") {
            let message = try decompressMessage(
                zstdGolden["ok.\(name).payload"]!, accepted: acceptD1(), maxSize: defaultMaxFrameSize)
            #expect(message == zstdGolden["ok.\(name).message"], "ok.\(name)")
        }
    }

    @Test func rejectsTheBadPayloads() {
        let names = goldenNames("bad")
        #expect(names.count == 9)
        for name in names {
            let payload = zstdGolden["bad.\(name).payload"]!
            for accepted in [acceptD1(), acceptD1(plain: true)] {
                let error = compressionError { () throws(CompressionError) in
                    try decompressMessage(payload, accepted: accepted, maxSize: defaultMaxFrameSize)
                }
                #expect(error?.kind == .invalid, "bad.\(name)")
            }
        }
    }

    @Test func acceptsMessagesWithoutADictionaryOnlyWhereIDZeroIs() throws {
        let payload = zstdGolden["plain.records.payload"]!
        let message = try decompressMessage(payload, accepted: acceptD1(plain: true), maxSize: defaultMaxFrameSize)
        #expect(message == zstdGolden["plain.records.message"])
        let error = compressionError { () throws(CompressionError) in
            try decompressMessage(payload, accepted: acceptD1(), maxSize: defaultMaxFrameSize)
        }
        #expect(error?.kind == .invalid)
    }

    @Test func rejectsADeclaredSizeOverTheLimitWithoutDecompressing() {
        let error = compressionError { () throws(CompressionError) in
            try decompressMessage(
                zstdGolden["too_large.zeros.payload"]!, accepted: acceptD1(), maxSize: defaultMaxFrameSize)
        }
        #expect(error?.kind == .tooLarge)
        let small = compressionError { () throws(CompressionError) in
            try decompressMessage(zstdGolden["ok.small.payload"]!, accepted: acceptD1(), maxSize: 70)
        }
        #expect(small?.kind == .tooLarge)
    }

    @Test func roundTripsWithADictionaryAndWithout() throws {
        let message = zstdGolden["ok.small.message"]!
        let withDictionary = try #require(compressMessage(message, .dictionary(goldenDictionary), level: 1))
        let header = try FrameHeader(withDictionary)
        #expect(header.dictionaryID == 1 && header.contentSize == UInt64(message.count) && !header.checksum)
        #expect(try decompressMessage(withDictionary, accepted: acceptD1(), maxSize: 1024) == message)

        let record = zstdGolden["plain.records.message"]!
        let plain = try #require(compressMessage(record, .plain, level: 1))
        let plainHeader = try FrameHeader(plain)
        #expect(plainHeader.dictionaryID == 0 && plainHeader.contentSize == UInt64(record.count))
        #expect(try decompressMessage(plain, accepted: [0: .plain], maxSize: 1024) == record)
    }

    @Test func leavesMessagesThatDoNotShrink() {
        #expect(compressMessage(zstdGolden["ok.raw_block.message"]!, .plain, level: 1) == nil)
        #expect(compressMessage([], .plain, level: 1) == nil)
    }

    @Test func framesAndNegotiationMessagesMatchTheGoldenVectors() throws {
        func check(_ name: String, _ type: FrameType, _ payload: [UInt8]) {
            #expect(payload == zstdGolden["\(name).payload"], "\(name)")
            #expect(encodeFrame(type, payload) == zstdGolden["\(name).frame"], "\(name)")
        }
        let info = DictionaryInfo(id: 1, fingerprint: goldenDictionary.fingerprint)
        check("zstd_message.small", .zstdMessage, zstdGolden["ok.small.payload"]!)
        check("zstd_stream_message.first", .zstdStreamMessage, zstdGolden["stream.plain.0.payload"]!)
        check(
            "request.dictionaries", .request,
            RpcRequest(method: "/svc/m", acceptDictionaries: [1, 300], dictionaryQuery: [info]).encode())
        check(
            "request.plain", .request,
            RpcRequest(method: "/svc/m", acceptDictionaries: [0], dictionaryQuery: [DictionaryInfo(id: 0)]).encode())
        check(
            "request.stream_compression", .request, RpcRequest(method: "/svc/m", streamCompression: .enabled).encode())
        check(
            "request.optimistic_stream_compression", .request,
            RpcRequest(method: "/svc/m", streamCompression: .optimistic).encode())
        #expect(try RpcAnswer.decode(zstdGolden["answer.dictionaries.payload"]!) == RpcAnswer(dictionaries: [info]))
        #expect(
            try RpcAnswer.decode(zstdGolden["answer.plain.payload"]!)
                == RpcAnswer(dictionaries: [DictionaryInfo(id: 0)]))
        #expect(try RpcAnswer.decode(zstdGolden["answer.stream_compression.payload"]!).streamCompression)
        let refused = try RpcStatus.decode(zstdGolden["status.refused_stream_compression.payload"]!)
        #expect(refused.code == 8 && refused.refusedStreamCompression)
        #expect(
            refusesOptimisticCall(
                Frame(type: .status, payload: zstdGolden["status.refused_stream_compression.payload"]!)))
    }
}

@Suite struct StreamCodecTests {
    @Test func decodesTheGoldenStreams() throws {
        for name in ["plain", "seeded", "reset", "empty"] {
            let decoder = StreamDecompressor()
            var i = 0
            while let payload = zstdGolden["stream.\(name).\(i).payload"] {
                let message = try decoder.decompress(
                    payload, accepted: acceptD1(plain: true), maxSize: defaultMaxFrameSize)
                #expect(message == zstdGolden["stream.\(name).\(i).message"], "stream.\(name).\(i)")
                i += 1
            }
            #expect(i >= 2, "stream.\(name)")
        }
    }

    @Test func rejectsTheBadFirstPayloads() {
        let names = goldenNames("stream_bad")
        #expect(names.count == 9)
        for name in names {
            let error = compressionError { () throws(CompressionError) in
                try StreamDecompressor().decompress(
                    zstdGolden["stream_bad.\(name).payload"]!, accepted: acceptD1(plain: true),
                    maxSize: defaultMaxFrameSize)
            }
            #expect(error?.kind == .invalid, "stream_bad.\(name)")
        }
    }

    @Test func rejectsADeclaredSizeOverTheLimitWithoutDecompressing() {
        let error = compressionError { () throws(CompressionError) in
            try StreamDecompressor().decompress(
                zstdGolden["stream_too_large.zeros.payload"]!, accepted: acceptD1(plain: true),
                maxSize: defaultMaxFrameSize)
        }
        #expect(error?.kind == .tooLarge)
    }

    @Test func rejectsAFrameFromADictionaryNotAccepted() {
        let error = compressionError { () throws(CompressionError) in
            try StreamDecompressor().decompress(
                zstdGolden["stream.seeded.0.payload"]!, accepted: [0: .plain], maxSize: defaultMaxFrameSize)
        }
        #expect(error?.kind == .invalid)
    }

    /// A stream long enough to end frames at the 60 KiB limit, with and without a dictionary, and
    /// with an empty message: every chunk decodes as it arrives, and each frame header is one
    /// receivers accept.
    @Test(arguments: [false, true]) func roundTripsAcrossFrames(seeded: Bool) throws {
        let encoder = StreamCompressor(dictionary: seeded ? goldenDictionary : nil, level: 1)
        let decoder = StreamDecompressor()
        let base = zstdGolden["ok.multi_segment.message"]!
        var frameStarts = 0
        var expectStart = true
        var inFrame = 0
        for i in 0..<120 {
            let message = i == 5 ? [] : base + Array("\(i)".utf8)
            let payload = encoder.compress(message)
            let (size, start) = try #require(Varint.decode(payload, at: 0))
            #expect(size == UInt64(message.count))
            if !message.isEmpty && expectStart {
                let header = try FrameHeader(payload[start...])
                #expect(!header.singleSegment && header.contentSize == nil && !header.checksum)
                #expect(header.window == 1 << 16)
                #expect(header.dictionaryID == (seeded ? 1 : 0))
                frameStarts += 1
            }
            let decoded = try decoder.decompress(payload, accepted: acceptD1(plain: true), maxSize: defaultMaxFrameSize)
            #expect(decoded == message)
            #expect(payload.count < message.count || message.count < 64)
            if !message.isEmpty {
                inFrame += message.count
                expectStart = inFrame >= streamFrameLimit
                if expectStart { inFrame = 0 }
            }
        }
        // About 180 KiB of messages: two frames end at 60 KiB, and a third is open.
        #expect(frameStarts == 3)
    }
}
