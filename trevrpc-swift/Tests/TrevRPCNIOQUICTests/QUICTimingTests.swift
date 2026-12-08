// Message arrival timing over native QUIC: a stream that records arrivals stamps each read it takes
// from swift-nio-quic, and one that does not stamps nothing.

import NIOCore
import NIOQUIC
import TestSupport
import Testing
import TrevRPC

@testable import TrevRPCNIOQUIC

@Suite(.timeLimit(.minutes(1)))
struct QUICTimingTests {
    let certificates: TestCertificates

    init() throws {
        certificates = try TestCertificates()
    }

    /// Opens a stream, with its reads stamped if `timed`, and has the server answer on it with
    /// `data` and the end of the stream; returns everything the stream read.
    func readAnswer(_ data: [UInt8], timed: Bool) async throws -> TimedBytes {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let dialer = QUICDialer(serverName: "localhost", trustRootsPath: certificates.ca)
        let connection = try await dialer.connect(
            to: DialTarget(host: "127.0.0.1", port: server.port, maxFrameSize: 1 << 20))
        defer { connection.close() }
        let stream = try await connection.openStream()
        if timed { stream.recordArrivals() }
        try await stream.write([1], end: false)
        await server.side.wait { $0.first?.readable == true }
        try await server.side.on(0) { stream, _ in
            stream.write(ByteBuffer(bytes: data))
            try? stream.flush(fin: true)
        }
        var received = TimedBytes(bytes: [], reads: [])
        while let read = try await stream.readTimed() {
            received.bytes += read.bytes
            received.reads += read.reads
        }
        return received
    }

    @Test func aTimedStreamStampsEveryByteItReads() async throws {
        let data = (0..<20000).map { UInt8(truncatingIfNeeded: $0) }
        let before = ContinuousClock.now
        let received = try await readAnswer(data, timed: true)
        let after = ContinuousClock.now
        #expect(received.bytes == data)
        let sizes = received.reads.map(\.size)
        #expect(sizes.reduce(0, +) == data.count && !sizes.contains(0))
        let stamps = received.reads.map(\.at)
        #expect(stamps == stamps.sorted())
        #expect(stamps.allSatisfy { $0 >= before && $0 <= after })
    }

    @Test func aStreamThatRecordsNothingIsNotStamped() async throws {
        let received = try await readAnswer([1, 2, 3], timed: false)
        #expect(received.bytes == [1, 2, 3] && received.reads.isEmpty)
    }
}
