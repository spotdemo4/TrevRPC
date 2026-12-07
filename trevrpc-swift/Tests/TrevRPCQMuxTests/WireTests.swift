// The QMux codec against testdata/qmux-golden-vectors.txt.

import Foundation
import NIOCore
import Testing
import TrevRPC

@testable import TrevRPCQMux

/// The hex entries of testdata/qmux-golden-vectors.txt, from `TREVRPC_QMUX_GOLDEN` or the checkout.
let golden: [String: [UInt8]] = {
    let path =
        ProcessInfo.processInfo.environment["TREVRPC_QMUX_GOLDEN"]
        ?? URL(fileURLWithPath: #filePath)
        .deletingLastPathComponent().deletingLastPathComponent().deletingLastPathComponent()
        .deletingLastPathComponent().appendingPathComponent("testdata/qmux-golden-vectors.txt").path
    let text = try! String(contentsOfFile: path, encoding: .utf8)
    var entries: [String: [UInt8]] = [:]
    for line in text.split(separator: "\n") where !line.hasPrefix("#") {
        let parts = line.split(separator: "=", maxSplits: 1).map { $0.trimmingCharacters(in: .whitespaces) }
        guard parts.count == 2 else { continue }
        entries[parts[0]] = hex(parts[1])
    }
    return entries
}()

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

let serverParameters = Parameters(
    maxIdleTimeout: 30000, initialMaxData: 16_777_216, initialMaxStreamDataBidiRemote: 4_194_308,
    initialMaxStreamsBidi: 65, maxRecordSize: 65536)
let clientParameters = Parameters(
    initialMaxData: 4_194_308, initialMaxStreamDataBidiLocal: 4_194_308, maxRecordSize: 65536)

@Suite struct GoldenTests {
    @Test func varints() {
        for (name, value): (String, UInt64) in [
            ("varint.1byte", 37), ("varint.2byte", 15293), ("varint.4byte", 494_878_333),
            ("varint.8byte", 151_288_809_941_952_652),
        ] {
            #expect(Varint.encode(value) == golden[name], "\(name)")
            #expect(Varint.decode(golden[name]!, at: 0)?.0 == value, "\(name)")
        }
    }

    @Test func framesEncodeAndDecode() throws {
        var stream: [UInt8] = []
        appendStreamFrame(0, offset: 0, Array("hi".utf8), fin: true, to: &stream)
        var offset: [UInt8] = []
        appendStreamFrame(4, offset: 16, Array("hi".utf8), fin: false, to: &offset)
        let encoded: [(String, [UInt8])] = [
            ("frame.stream.fin", stream),
            ("frame.stream.offset", offset),
            ("frame.reset_stream", resetStreamFrame(0, code: 1, finalSize: 5)),
            ("frame.stop_sending", stopSendingFrame(0, code: 1)),
            ("frame.max_data", maxDataFrame(65)),
            ("frame.max_stream_data", maxStreamDataFrame(4, 1028)),
            ("frame.max_streams_bidi", maxStreamsBidiFrame(65)),
            ("frame.application_close", applicationCloseFrame(code: 0, reason: "bye")),
            (
                "frame.transport_close",
                transportCloseFrame(code: TransportError.protocolViolation.rawValue, frameType: 0x08, reason: "")
            ),
            ("frame.ping", pingFrame(FrameCode.ping, sequence: 1)),
            ("frame.ping_response", pingFrame(FrameCode.pingResponse, sequence: 1)),
            ("params.server", serverParameters.encode()),
            ("params.client", clientParameters.encode()),
        ]
        for (name, data) in encoded {
            #expect(data == golden[name], "\(name)")
            #expect(try parseFrames(golden[name]!).count == 1, "\(name)")
        }
        let decoded = try #require(try parseFrames(golden["frame.stream.offset"]!).first)
        #expect(
            decoded.streamID == 4 && decoded.offset == 16 && Array(decoded.data) == Array("hi".utf8) && !decoded.fin)
        let close = try #require(try parseFrames(golden["frame.transport_close"]!).first)
        #expect(close.type == FrameCode.connectionClose && close.code == 0x0A && close.frameType == 0x08)
    }

    @Test func parametersDecode() throws {
        for (name, expected) in [("params.server", serverParameters), ("params.client", clientParameters)] {
            let frame = try #require(try parseFrames(golden[name]!).first)
            #expect(try Parameters.decode(frame.data) == expected, "\(name)")
        }
    }

    @Test func recordsAndMessages() {
        var frames: [UInt8] = []
        appendStreamFrame(0, offset: 0, Array("hi".utf8), fin: true, to: &frames)
        frames.append(contentsOf: maxDataFrame(65))
        #expect(frames == golden["message.stream_and_max_data"])
        #expect(record(frames) == golden["record.stream_and_max_data"])
        #expect(
            Array(recordBuffer(frames, ByteBufferAllocator()).readableBytesView)
                == golden["record.stream_and_max_data"])
    }

    @Test func invalidFramesAreRejectedWithTheirError() {
        let codes: [String: TransportError] = [
            "frame_encoding": .frameEncoding, "protocol_violation": .protocolViolation,
            "transport_parameter": .transportParameter,
        ]
        let names = golden.keys.filter { $0.hasPrefix("invalid.") }.sorted()
        #expect(!names.isEmpty)
        for name in names {
            let expected = codes[String(name.split(separator: ".")[1])]
            func decode(_ data: [UInt8]) throws(QMuxError) {
                for frame in try parseFrames(data) {
                    if frame.type == FrameCode.transportParameters {
                        _ = try Parameters.decode(frame.data)
                    } else if frame.type == FrameCode.datagram || frame.type == FrameCode.datagramWithLength {
                        // The session refuses DATAGRAM frames, as it advertises none.
                        throw QMuxError(.protocolViolation, frame.type, "datagram")
                    }
                }
            }
            do {
                try decode(golden[name]!)
                Issue.record("\(name) decoded")
            } catch {
                #expect(error.code == expected, "\(name)")
            }
        }
    }

    @Test func theClientsConnectionWindowHoldsManyFramesUpTo16MiB() {
        let standard = Parameters.client(maxFrameSize: 4 << 20, idleTimeout: .seconds(30))
        #expect(standard.initialMaxStreamDataBidiLocal == (4 << 20) + 16)
        #expect(standard.initialMaxData == 16 << 20)
        #expect(standard.maxIdleTimeout == 30000)
        #expect(standard.initialMaxStreamsBidi == 0)
        let small = Parameters.client(maxFrameSize: 1024, idleTimeout: .seconds(30))
        #expect(small.initialMaxStreamDataBidiLocal == 1040)
        #expect(small.initialMaxData == 64 * 1040)
    }
}
