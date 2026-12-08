// Spreading a channel's calls over several connections: when the pool spreads and grows, which
// connection a call gets, and when the connections it added close.

import Synchronization
import Testing

@testable import TrevRPC

/// A connection that reports a load, over a round trip short enough that two streams crowd it.
func loadedConnection() -> FakeConnection {
    FakeConnection(load: ConnectionLoad(bytes: 0, smoothedRTT: .microseconds(200)))
}

/// A channel's connection over `transport`.
func poolConnection(_ transport: FakeConnection) -> Channel.Connection {
    Channel.Connection(transport: transport, metadataState: ConnectionMetadataState(), flows: nil)
}

/// A channel over `connections`, dialed in order, which spreads its calls once two streams crowd a
/// connection, and closes the connections it added after `idle` unused.
func pooledChannel(
    _ connections: [FakeConnection], min: Int = 1, max: Int = 4, idle: Duration = .seconds(30)
) throws -> (Channel, FakeDialer) {
    let dialer = FakeDialer(connections)
    let options = ChannelOptions(
        maxQUICConnections: max, minQUICConnections: min, quicCrowdedDialWait: .seconds(10),
        quicConnectionIdleTimeout: idle)
    return (try Channel(address: "localhost:1", dialer: dialer, options: options), dialer)
}

@Suite struct PoolTests {
    @Test func aConnectionIsCrowdedByStreamsThatCouldOutrunTheCallRate() {
        // On loopback two calls in flight could already make 10,000 round trips a second.
        #expect(crowded(calls: 2, rttMicros: 200, callRate: 5_000))
        #expect(!crowded(calls: 1, rttMicros: 1, callRate: 5_000), "one call never crowds")
        // Over a 20 ms round trip, 64 calls make at most 3,200; 100 make 5,000.
        #expect(!crowded(calls: 64, rttMicros: 20_000, callRate: 5_000))
        #expect(crowded(calls: 100, rttMicros: 20_000, callRate: 5_000))
        // An unmeasured round trip counts as the shortest.
        #expect(crowded(calls: 2, rttMicros: 0, callRate: 5_000))
        // The arithmetic saturates instead of overflowing.
        #expect(crowded(calls: .max, rttMicros: .max, callRate: 1))
    }

    @Test func ratesForSeveralConnectionsSaturate() {
        #expect(saturated(5_000, times: 3) == 15_000)
        // A rate of `.max`, which turns spreading off, stays out of reach for any count.
        #expect(saturated(.max, times: 2) == .max)
    }

    @Test func ratesAreMeasuredOverWindows() {
        let load = Load(clock: { 0 })
        let none = Rates(calls: 0, bytes: 0)
        // No window has ended yet, so bytes are not read: they would show in the rates.
        for millis in 0..<50 {
            #expect(load.record(atMillis: millis) { 1 << 40 } == none)
        }
        // The 51st call ends a 100 ms window of 51 calls and 2 MB.
        #expect(load.record(atMillis: 100) { 2_000_000 } == Rates(calls: 510, bytes: 20_000_000))
        // A window stretched by a pause reads low.
        #expect(load.record(atMillis: 1100) { 0 } == Rates(calls: 1, bytes: 0))
        for index in 0..<999 {
            _ = load.record(atMillis: 1100 + index / 10) { 0 }
        }
        #expect(load.record(atMillis: 1200) { 0 }.calls == 10_000)
    }

    @Test func callsSpreadOnceTheyStartFasterThanTheCallRate() async throws {
        let first = loadedConnection()
        let second = loadedConnection()
        let now = Atomic(0)
        let dials = Atomic(0)
        var options = ChannelOptions(maxQUICConnections: 4, quicConnectionCallRate: 10)
        options.quicCrowdedDialWait = .zero
        let pool = ConnectionPool(
            primary: poolConnection(first), settings: PoolSettings(options), clock: { now.load(ordering: .relaxed) }
        ) {
            dials.add(1, ordering: .relaxed)
            return poolConnection(second)
        }
        // Below the call rate every call goes to the channel's own connection, however many are in
        // flight, and nothing is dialed.
        let early = await (0..<3).asyncMap { _ in await pool.place(streaming: false, primaryOnly: false) }
        #expect(early.allSatisfy { $0.connection.transport === first })
        #expect(dials.load(ordering: .relaxed) == 0)

        // A window of 4 calls in 100 ms is 40 a second, over the rate: the next call, finding every
        // connection busy, dials another, and the call after it goes there.
        now.store(100, ordering: .relaxed)
        let busy = await pool.place(streaming: false, primaryOnly: false)
        #expect(busy.connection.transport === first)
        await pool.waitForDial(until: .now + .seconds(10))
        #expect(dials.load(ordering: .relaxed) == 1)
        let spread = await pool.place(streaming: false, primaryOnly: false)
        #expect(spread.connection.transport === second)
        // A call with a datagram flow stays on the channel's own connection.
        let flowed = await pool.place(streaming: false, primaryOnly: true)
        #expect(flowed.connection.transport === first)
        for lease in early + [busy, spread, flowed] { lease.release() }
        pool.close()
    }

    @Test func aTransportThatReportsNoLoadKeepsOneConnection() async throws {
        let first = FakeConnection()
        let (channel, dialer) = try pooledChannel([first, FakeConnection()])
        defer { channel.close() }
        let calls = (0..<4).map { _ in channel.bidiStream(bidiMethod) }
        for _ in calls { _ = await first.accept() }
        for call in calls { await call.core.started }
        let dials = dialer.dials
        #expect(dials == 1)
        for call in calls { call.cancel() }
    }

    @Test func crowdedStreamsSpreadOverAConnectionThePoolDials() async throws {
        let first = loadedConnection()
        let second = loadedConnection()
        let (channel, dialer) = try pooledChannel([first, second])
        defer { channel.close() }
        // Two streams fit on the channel's own connection; the third finds it crowded, waits for
        // the connection the pool dials, and opens its stream there.
        let calls = (0..<2).map { _ in channel.bidiStream(bidiMethod) }
        for _ in calls { _ = await first.accept() }
        let third = channel.bidiStream(bidiMethod)
        _ = await second.accept()
        let dials = dialer.dials
        #expect(dials == 2)
        let open = channel.connections.count
        #expect(open == 2)
        for call in calls + [third] { call.cancel() }
    }

    @Test func aPoolWithAMinimumSpreadsEveryCallFromTheStart() async throws {
        let first = loadedConnection()
        let second = loadedConnection()
        let (channel, dialer) = try pooledChannel([first, second], min: 2)
        defer { channel.close() }
        try await channel.connect()
        let dials = dialer.dials
        #expect(dials == 2)
        // Each call goes to the connection with the fewest calls in flight.
        let one = channel.bidiStream(bidiMethod)
        _ = await first.accept()
        let two = channel.bidiStream(bidiMethod)
        _ = await second.accept()
        one.cancel()
        two.cancel()
    }

    @Test func anAddedConnectionClosesOnceIdle() async throws {
        let first = loadedConnection()
        let second = loadedConnection()
        let (channel, _) = try pooledChannel([first, second], idle: .milliseconds(20))
        defer { channel.close() }
        let calls = (0..<2).map { _ in channel.bidiStream(bidiMethod) }
        for _ in calls { _ = await first.accept() }
        let third = channel.bidiStream(bidiMethod)
        _ = await second.accept()
        third.cancel()
        // Unused now, the added connection closes; the channel's own stays.
        await second.waitClosed()
        let open = first.isOpen
        #expect(open)
        for call in calls { call.cancel() }
    }

    @Test func anAddedConnectionOutlivesItsGenerationUntilItsLastCallEnds() async throws {
        let first = loadedConnection()
        let second = loadedConnection()
        let next = FakeConnection()
        let (channel, _) = try pooledChannel([first, second, next])
        defer { channel.close() }
        let calls = (0..<2).map { _ in channel.bidiStream(bidiMethod) }
        for _ in calls { _ = await first.accept() }
        let third = channel.bidiStream(bidiMethod)
        _ = await second.accept()
        await third.core.started

        // The channel's own connection fails, and the next call starts a new generation; the call
        // on the added connection runs on.
        first.drop("network down")
        let later = channel.bidiStream(bidiMethod)
        _ = await next.accept()
        let open = second.isOpen
        #expect(open)
        third.cancel()
        await second.waitClosed()
        later.cancel()
    }

    @Test func aFallbackDialerDialsMoreConnectionsWithItsPrimaryOnly() async throws {
        let primary = FakeConnection()
        let primaryDialer = FakeDialer(connection: primary)
        let fallbackDialer = FakeDialer(connection: FakeConnection())
        let dialer = FallbackDialer(primary: primaryDialer, fallback: fallbackDialer, fallbackDelay: .zero)
        let connection = try await dialer.connectAnother(to: DialTarget(host: "localhost", port: 1, maxFrameSize: 1))
        #expect(connection === primary)
        let fallbackDials = fallbackDialer.dials
        #expect(fallbackDials == 0)
    }
}

extension Sequence where Element: Sendable {
    func asyncMap<T>(_ transform: (Element) async -> T) async -> [T] {
        var results: [T] = []
        for element in self { results.append(await transform(element)) }
        return results
    }
}
