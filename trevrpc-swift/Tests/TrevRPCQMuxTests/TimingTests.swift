// Message arrival timing over QMux: a stream that records arrivals stamps each record that brings
// its data as the session handles it, once per record.

import NIOCore
import Testing
import TrevRPC

@testable import TrevRPCQMux

struct TimingTests {
    @Test func aTimedStreamStampsEachRecordAsItArrives() async throws {
        let peer = try await Peer.make()
        try await peer.handshake(server)
        let stream = try await peer.session.openStream(priority: nil)
        stream.recordArrivals()
        try await stream.write([1], end: false)
        _ = try await peer.receive()
        // Two STREAM frames in one record, then a record of its own.
        try await peer.send(streamFrame(0, [1, 2, 3]) + streamFrame(0, offset: 3, [4, 5]))
        let between = ContinuousClock.now
        try await peer.send(streamFrame(0, offset: 5, [6]))
        let read = try #require(try await stream.readTimed())
        #expect(read.bytes == [1, 2, 3, 4, 5, 6])
        #expect(read.reads.map(\.size) == [3, 2, 1])
        // The frames of one record share its stamp, taken when it arrived, not when it was read.
        let stamps = read.reads.map(\.at)
        #expect(stamps[0] == stamps[1])
        #expect(stamps[0] <= between && stamps[2] >= between)
    }

    @Test func aStreamThatRecordsNothingIsNotStamped() async throws {
        let peer = try await Peer.make()
        try await peer.handshake(server)
        let stream = try await peer.session.openStream(priority: nil)
        try await stream.write([1], end: false)
        _ = try await peer.receive()
        try await peer.send(streamFrame(0, [1, 2, 3]))
        let read = try #require(try await stream.readTimed())
        #expect(read.bytes == [1, 2, 3] && read.reads.isEmpty)
    }
}
