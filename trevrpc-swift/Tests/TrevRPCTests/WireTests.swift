// Frames and control messages against testdata/wire-golden-vectors.txt.

import Foundation
import Testing

@testable import TrevRPC

/// The entries of a golden vector file of testdata/ as text, from the environment variable
/// `variable` or the checkout.
func goldenEntries(_ variable: String, _ file: String) -> [String: String] {
    let path =
        ProcessInfo.processInfo.environment[variable]
        ?? URL(fileURLWithPath: #filePath)
        .deletingLastPathComponent().deletingLastPathComponent().deletingLastPathComponent()
        .deletingLastPathComponent().appendingPathComponent("testdata/\(file)").path
    let text = try! String(contentsOfFile: path, encoding: .utf8)
    var entries: [String: String] = [:]
    for line in text.split(separator: "\n") where !line.hasPrefix("#") {
        let parts = line.split(separator: "=", maxSplits: 1, omittingEmptySubsequences: false)
            .map { $0.trimmingCharacters(in: .whitespaces) }
        guard parts.count == 2 else { continue }
        entries[parts[0]] = parts[1]
    }
    return entries
}

/// The hex entries of `entries`, decoded; an empty value is zero bytes.
func goldenBytes(_ entries: [String: String]) -> [String: [UInt8]] {
    entries.compactMapValues { value in
        value.allSatisfy(\.isHexDigit) && value.count % 2 == 0 ? hex(value) : nil
    }
}

/// The entries of testdata/wire-golden-vectors.txt as text, from `TREVRPC_WIRE_GOLDEN` or the
/// checkout.
let goldenText = goldenEntries("TREVRPC_WIRE_GOLDEN", "wire-golden-vectors.txt")

/// The hex entries, decoded.
let golden = goldenBytes(goldenText)

func hex(_ text: String) -> [UInt8] {
    var bytes: [UInt8] = []
    var index = text.startIndex
    while index < text.endIndex {
        let next = text.index(index, offsetBy: 2)
        bytes.append(UInt8(text[index..<next], radix: 16)!)
        index = next
    }
    return bytes
}

func check(_ name: String, _ type: FrameType, _ payload: [UInt8]) {
    #expect(payload == golden["\(name).payload"], "\(name)")
    #expect(encodeFrame(type, payload) == golden["\(name).frame"], "\(name)")
}

@Suite struct VarintTests {
    @Test func roundTripsEveryLength() {
        for value: UInt64 in [0, 63, 64, 16383, 16384, 1_073_741_823, 1_073_741_824, Varint.max] {
            let encoded = Varint.encode(value)
            #expect(encoded.count == Varint.length(value))
            let decoded = Varint.decode(encoded, at: 0)
            #expect(decoded?.0 == value)
            #expect(decoded?.1 == encoded.count)
        }
    }

    @Test func acceptsNonMinimalEncodings() {
        #expect(Varint.decode([0x40, 0x01], at: 0)?.0 == 1)
        #expect(Varint.decode([0xC0, 0, 0, 0, 0, 0, 0, 0x01], at: 0)?.0 == 1)
    }

    @Test func reportsTruncation() {
        #expect(Varint.decode([UInt8](), at: 0) == nil)
        #expect(Varint.decode([0x40], at: 0) == nil)
        #expect(Varint.decode([0x80, 0, 0], at: 0) == nil)
    }
}

@Suite struct ReceiveWindowTests {
    @Test func theConnectionHoldsSixtyFourStreamWindowsUpTo16MiB() {
        #expect(ReceiveWindows.stream(maxFrameSize: 1024) == 1040)
        #expect(ReceiveWindows.connection(maxFrameSize: 1024) == 1040 * 64)
        #expect(ReceiveWindows.connection(maxFrameSize: defaultMaxFrameSize) == 16 * 1024 * 1024)
        // Never less than one stream window, however large the frame.
        #expect(ReceiveWindows.connection(maxFrameSize: 32 * 1024 * 1024) == 32 * 1024 * 1024 + 16)
    }
}

@Suite struct GoldenEncodingTests {
    @Test func requests() {
        check("request.unary", .request, RpcRequest(method: "/svc/m").encode())
        check(
            "request.bidi_timeout", .request,
            RpcRequest(method: "/svc/m", kind: .bidiStreaming, timeoutNanos: 123_456).encode())
        check(
            "request.metadata", .request,
            RpcRequest(method: "/svc/m", metadata: ["authorization": Array("ok".utf8)]).encode())
        check(
            "request.datagram_flow", .request,
            RpcRequest(method: "/svc/m", kind: .bidiStreaming, datagramFlow: 1).encode())
        check(
            "request.message_streams", .request,
            RpcRequest(method: "/svc/m", kind: .serverStreaming, datagramFlow: 1, messageStreams: true).encode())
        check(
            "request.connection_metadata_offer", .request,
            RpcRequest(
                method: "/svc/m",
                connectionMetadata: ConnectionMetadataField(id: 1, metadata: ["authorization": Array("ok".utf8)])
            ).encode())
        check(
            "request.connection_metadata_reference", .request,
            RpcRequest(
                method: "/svc/m", metadata: ["x-a": Array("1".utf8)], connectionMetadata: ConnectionMetadataField(id: 1)
            ).encode())
        check(
            "request.priority", .request,
            RpcRequest(method: "/svc/m", kind: .serverStreaming, priority: RpcPriority(urgency: 6, incremental: true))
                .encode())
        check(
            "request.priority_urgent", .request,
            RpcRequest(method: "/svc/m", priority: RpcPriority(urgency: 0)).encode())
    }

    @Test func counts() {
        check("datagram_count.one", .datagramCount, Varint.encode(1))
        check("datagram_count.large", .datagramCount, Varint.encode(300))
        check("stream_count.one", .streamCount, Varint.encode(1))
        check("stream_count.large", .streamCount, Varint.encode(300))
    }

    @Test func priorityUpdates() {
        check("priority_update.background", .priorityUpdate, RpcPriority(urgency: 6, incremental: true).encode())
        check("priority_update.urgent", .priorityUpdate, RpcPriority(urgency: 0).encode())
    }

    @Test func messages() {
        check("message.hi", .message, Array("hi".utf8))
        check("message.empty", .message, [])
    }

    @Test func grease() {
        var frame: [UInt8] = []
        Varint.append(0x40, to: &frame)
        Varint.append(3, to: &frame)
        frame.append(contentsOf: [0, 1, 2])
        #expect(frame == golden["grease.two_byte_type.frame"])
    }
}

@Suite struct GoldenDecodingTests {
    @Test func headers() throws {
        #expect(try RpcHeaders.decode(golden["headers.metadata.payload"]!).metadata == ["x-a": Array("1".utf8)])
        #expect(try RpcHeaders.decode(golden["headers.empty.payload"]!).metadata == [:])
    }

    @Test func answers() throws {
        #expect(try RpcAnswer.decode(golden["answer.connection_metadata.payload"]!).connectionMetadata == 1)
        #expect(try RpcAnswer.decode(golden["answer.empty.payload"]!) == RpcAnswer())
        let streams = try RpcAnswer.decode(golden["answer.message_streams.payload"]!)
        #expect(streams.messageStreams)
        #expect(streams.connectionMetadata == 0)
    }

    @Test func prioritiesReadAsRFC9218Says() throws {
        // An absent urgency is 3, urgencies above 7 count as 7, and an absent incremental is false.
        #expect(try RpcPriority.decode([]) == RpcPriority(urgency: 3))
        #expect(try RpcPriority.decode(hex("1001")) == RpcPriority(urgency: 3, incremental: true))
        #expect(try RpcPriority.decode(hex("0808")) == RpcPriority(urgency: 7))
        #expect(try RpcPriority.decode(hex("08ffffffff0f")) == RpcPriority(urgency: 7))
        #expect(throws: WireError.self) { try RpcPriority.decode(hex("0a00")) }
        for name in ["priority_update.background", "priority_update.urgent"] {
            var reader = FrameReader()
            reader.feed(golden["\(name).frame"]!)
            let frame = try #require(try reader.next())
            #expect(frame.type == .priorityUpdate)
            #expect(try RpcPriority.decode(frame.payload).encode() == golden["\(name).payload"])
        }
    }

    @Test func statuses() throws {
        #expect(try RpcStatus.decode(golden["status.ok.payload"]!) == RpcStatus())
        let unavailable = try RpcStatus.decode(golden["status.unavailable.payload"]!)
        #expect(unavailable.code == 14 && unavailable.message == "down")
        let metadata = try RpcStatus.decode(golden["status.metadata.payload"]!)
        #expect(metadata.code == 9 && metadata.message == "stop" && metadata.metadata == ["x-t": Array("2".utf8)])
        let details = try RpcStatus.decode(golden["status.details.payload"]!)
        #expect(details.code == 3 && details.message == "bad")
        #expect(details.details == [StatusDetail(type: "x.Y", value: hex("0801"))])
    }

    /// The names of the byte streams a receiver reads as frames: `stream.*`, not message streams.
    static let streams = golden.keys.filter { $0.hasPrefix("stream.") && $0.hasSuffix(".stream") }.sorted()

    @Test func streamsYieldTheirKnownFramesAtEverySplit() throws {
        #expect(!Self.streams.isEmpty)
        for name in Self.streams {
            let base = String(name.dropLast(".stream".count))
            let bytes = golden[name]!
            let want = try framesEntry(base)
            for split in 0...bytes.count {
                var reader = FrameReader()
                var got: [String] = []
                for piece in [bytes[..<split], bytes[split...]] {
                    reader.feed(piece)
                    while let frame = try reader.next() {
                        got.append(describe(frame))
                    }
                }
                #expect(got == want, "\(base) split at \(split)")
                #expect(reader.buffered == 0, "\(base) split at \(split)")
            }
        }
    }

    @Test func streamsByteByByte() throws {
        for name in Self.streams {
            let base = String(name.dropLast(".stream".count))
            var reader = FrameReader()
            var got: [String] = []
            for byte in golden[name]! {
                reader.feed([byte])
                while let frame = try reader.next() {
                    got.append(describe(frame))
                }
            }
            #expect(got == (try framesEntry(base)), "\(base)")
        }
    }

    @Test func rejectsAnOversizedFrameFromItsHeader() {
        var reader = FrameReader(maxFrameSize: 4)
        reader.feed([0x21, 0x05])
        #expect(throws: RPCError(.resourceExhausted, "frame of 5 bytes exceeds the 4-byte limit")) {
            try reader.next()
        }
    }
}

/// The `name.frames` entry: `type:payload` pairs, comma separated.
func framesEntry(_ base: String) throws -> [String] {
    guard let value = goldenText["\(base).frames"] else { throw WireError("no \(base).frames entry") }
    return value.isEmpty ? [] : value.split(separator: ",").map(String.init)
}

func describe(_ frame: Frame) -> String {
    "\(String(frame.type.rawValue, radix: 16)):\(frame.payload.map { String(format: "%02x", $0) }.joined())"
}
