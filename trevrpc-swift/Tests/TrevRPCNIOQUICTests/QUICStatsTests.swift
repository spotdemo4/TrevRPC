// The stats of a native QUIC connection: what SwiftNetwork's snapshot holds, and that the client
// finds the SwiftNetwork connection under swift-nio-quic's, which these tests pin to the versions
// Package.swift does.

import NIOCore
import NIOQUIC
@_spi(Essentials) @_spi(ProtocolProvider) import SwiftNetwork
import TestSupport
import Testing
import TrevRPC

@testable import TrevRPCNIOQUIC

@Suite struct QUICSnapshotTests {
    @Test func aSnapshotWithAPathHasTheRTTsAndTheWindow() {
        var snapshot = DataTransferSnapshot()
        snapshot.transportSmoothedRTT = .microseconds(1500)
        snapshot.transportMinimumRTT = .microseconds(900)
        snapshot.transportCurrentRTT = .microseconds(1200)
        snapshot.transportRTTVariance = .microseconds(400)
        snapshot.transportCongestionWindow = 14720
        let stats = quicStats(snapshot)
        #expect(
            stats
                == ConnectionStats(
                    transport: .quic, smoothedRTT: .microseconds(1500), minRTT: .microseconds(900),
                    latestRTT: .microseconds(1200), rttVariation: .microseconds(400), congestionWindow: 14720))
    }

    @Test func aPathWithoutAnRTTSampleHasOnlyTheWindow() {
        var snapshot = DataTransferSnapshot()
        snapshot.transportSmoothedRTT = .milliseconds(333)
        snapshot.transportMinimumRTT = invalidRTT
        snapshot.transportRTTVariance = .microseconds(166_500)
        snapshot.transportCongestionWindow = 14720
        let stats = quicStats(snapshot)
        #expect(stats == ConnectionStats(transport: .quic, congestionWindow: 14720))
    }

    @Test func aSnapshotWithoutAPathHasOnlyTheTransport() {
        let stats = quicStats(DataTransferSnapshot())
        #expect(stats == ConnectionStats(transport: .quic))
    }
}

@Suite(.timeLimit(.minutes(1)))
struct QUICStatsTests {
    let certificates: TestCertificates

    init() throws {
        certificates = try TestCertificates()
    }

    func connect(_ server: TestServer) async throws -> QUICClientConnection {
        let dialer = QUICDialer(serverName: "localhost", trustRootsPath: certificates.ca)
        let connection = try await dialer.connect(
            to: DialTarget(host: "127.0.0.1", port: server.port, maxFrameSize: 4 << 20))
        return try #require(connection as? QUICClientConnection)
    }

    @Test func theClientFindsSwiftNetworksConnection() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        let found = try await connection.connection.eventLoop.submit { connection.stats.found }.get()
        #expect(found)
    }

    @Test func aConnectionsLoadHasItsRTTFromTheStart() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        // Read without waiting, before any refresh: the dial read the RTT the handshake measured,
        // so a channel spreading its calls never takes a new connection's round trip for 0.
        let load = try #require(connection.load())
        let rtt = try #require(load.smoothedRTT)
        #expect(rtt > .zero && rtt < .seconds(1))
        #expect(load.bytes == 0)
    }

    @Test func aConnectionReportsItsRTTsAndWindowUntilItCloses() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let connection = try await connect(server)
        defer { connection.close() }
        let stats = await connection.connectionStats()
        let transport = stats.transport
        #expect(transport == .quic)
        // The handshake took the first RTT sample.
        let smoothed = try #require(stats.smoothedRTT)
        let minimum = try #require(stats.minRTT)
        let latest = try #require(stats.latestRTT)
        let variation = try #require(stats.rttVariation)
        #expect(minimum > .zero && minimum < .seconds(1))
        #expect(smoothed > .zero && smoothed < .seconds(1))
        #expect(latest >= .zero && latest < .seconds(1))
        #expect(variation >= .zero && variation < .seconds(1))
        let window = try #require(stats.congestionWindow)
        #expect(window > 0)
        // SwiftNetwork keeps its counts outside its SPI.
        let counts = [stats.bytesSent, stats.packetsSent, stats.bytesLost, stats.packetsLost]
        #expect(counts == [nil, nil, nil, nil])

        connection.close()
        let closed = await connection.connectionStats()
        #expect(closed == ConnectionStats(transport: .quic))
    }

    @Test func aChannelOverQUICReportsItsConnectionsStats() async throws {
        let server = try await TestServer(certificates: certificates)
        defer { server.channel.close(promise: nil) }
        let dialer = QUICDialer(serverName: "localhost", trustRootsPath: certificates.ca)
        let channel = try Channel(address: "127.0.0.1:\(server.port)", dialer: dialer)
        let before = await channel.connectionStats()
        #expect(before == nil)
        try await channel.connect()
        let stats = await channel.connectionStats()
        let window = stats?.congestionWindow
        #expect(window != nil)
        channel.close()
        let after = await channel.connectionStats()
        #expect(after == nil)
    }
}
