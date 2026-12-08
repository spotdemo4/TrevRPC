// Channel.connectionStats(): what it reads from the transport of the current connection, and that
// it reads nothing without one.

import Synchronization
import Testing

@testable import TrevRPC

/// A connection whose transport reports `stats`, until it closes.
final class StatsConnection: ClientConnection {
    let stats: ConnectionStats
    private let open = Atomic(true)

    init(_ stats: ConnectionStats) {
        self.stats = stats
    }

    var kind: TransportKind { stats.transport }
    var isOpen: Bool { open.load(ordering: .acquiring) }

    func openStream(priority: Priority?) async throws -> any ClientStream {
        throw RPCError(.unavailable, "no streams")
    }

    func close() {
        open.store(false, ordering: .releasing)
    }

    func connectionStats() async -> ConnectionStats {
        stats
    }
}

/// Hands out one connection.
struct OneDialer: Dialer {
    let connection: any ClientConnection

    func connect(to target: DialTarget) async throws -> any ClientConnection {
        connection
    }
}

@Suite struct ConnectionStatsTests {
    static let stats = ConnectionStats(
        transport: .qmux, smoothedRTT: .milliseconds(20), minRTT: .milliseconds(15), latestRTT: nil,
        rttVariation: .milliseconds(5), congestionWindow: 14_480, bytesSent: 4096, packetsSent: 12, bytesLost: 0,
        packetsLost: 0)

    @Test func aChannelWithoutAConnectionHasNoStats() async throws {
        let channel = try Channel(address: "localhost:1", dialer: OneDialer(connection: StatsConnection(Self.stats)))
        let stats = await channel.connectionStats()
        #expect(stats == nil)
    }

    @Test func aChannelReportsTheStatsOfItsConnectionsTransport() async throws {
        let channel = try Channel(address: "localhost:1", dialer: OneDialer(connection: StatsConnection(Self.stats)))
        try await channel.connect()
        let stats = await channel.connectionStats()
        #expect(stats == Self.stats)
    }

    @Test func aChannelWhoseConnectionClosedHasNoStats() async throws {
        let connection = StatsConnection(Self.stats)
        let channel = try Channel(address: "localhost:1", dialer: OneDialer(connection: connection))
        try await channel.connect()
        connection.close()
        let stats = await channel.connectionStats()
        #expect(stats == nil)
    }

    @Test func aTransportWithoutStatsReportsOnlyItsTransport() async throws {
        let channel = try Channel(address: "localhost:1", dialer: FakeDialer(connection: FakeConnection()))
        try await channel.connect()
        let stats = await channel.connectionStats()
        #expect(stats == ConnectionStats(transport: .quic))
    }
}
