// Spreading a channel's native QUIC calls over several connections to its server, as the Rust and
// Erlang channels do.
//
// swift-nio-quic runs everything of a connection on one event loop thread: its packets, its streams,
// and every call's reads and writes. That thread saturates long before the client's other cores do:
// on the bench host, 64 concurrent unary calls over one connection kept it 100% busy at a quarter of
// the Go client's rate, and four connections, on four event loops, ran 2.6 times as many. The load
// follows how fast calls start, not how many are in flight: on a slow link many calls wait a round
// trip each without touching the thread.
//
// A pool starts with its generation's connection. While the channel starts calls faster than its
// call rate, or moves bytes faster than its byte rate, it places each call on the connection with
// the fewest in flight, and dials another, up to its limit, when every connection carries one of
// those rates and two calls. Below both, every call goes to the generation's connection, so the ones
// the pool added fall idle and close; they also close when the generation ends, once their last call
// does. A pool with a minimum above one keeps that many open from the start, never closes them for
// being idle, and spreads every call over its connections whatever the rates.
//
// Streaming calls stay open, so the rates miss them once they started, and a call never moves to
// another connection. A connection whose streaming calls in flight could each make a round trip
// faster than the call rate allows, at its round trip time, is therefore crowded too: the pool
// spreads and grows as it does at the rates, and a streaming call that finds every connection
// crowded waits up to `crowdedDialWait` for the connection the pool dials. On a slow link many
// streams fit in a round trip without crowding it (64 over 20 ms make at most 3,200 round trips a
// second), so such a channel keeps one connection, and one congestion controller. Unary calls end,
// so the call rate measures them as they are.
//
// Only a transport that reports its load spreads: QMux over TLS keeps one connection.

import Synchronization

#if canImport(Darwin)
    import Darwin
#elseif canImport(Glibc)
    import Glibc
#elseif canImport(Musl)
    import Musl
#endif

/// The default limit on a channel's QUIC connections: half the processors online, from one to four.
/// Each connection runs on an event loop thread of its own, so more connections than half the cores
/// only compete with the calls' tasks.
public func defaultMaxQUICConnections() -> Int {
    min(max(Int(sysconf(Int32(_SC_NPROCESSORS_ONLN))) / 2, 1), 4)
}

/// How many calls per second, per connection, a pool spreads and grows at, by default. One
/// connection's event loop ran about 15,000 unary calls a second on the bench host, while 64 calls
/// over a 20 ms round trip start only 3,200.
public let defaultQUICConnectionCallRate = 5_000

/// How many bytes per second, per connection, a pool spreads and grows at, by default: well below
/// what one connection carries, and more than a 100 Mbit/s link can.
public let defaultQUICConnectionByteRate = 20_000_000

/// How long a streaming call that finds every connection crowded waits for the connection the pool
/// dials, by default. Only a short round trip crowds a connection, so the handshake is quick.
public let defaultQUICCrowdedDialWait = Duration.milliseconds(100)

/// How long a connection a pool added may go unused before it closes, by default.
public let defaultQUICConnectionIdleTimeout = Duration.seconds(30)

/// A new call dials another connection only if it finds at least this many calls on every one, so
/// that the calls can use it.
private let busyCalls = 2

/// The shortest window the rates are measured over, in milliseconds.
private let rateWindowMillis = 100

/// How long a pool waits after a failed dial before it dials again.
private let dialRetry = Duration.seconds(5)

/// What a pool spreads calls by.
struct PoolSettings: Sendable {
    var min: Int
    var max: Int
    /// Calls per second, per connection, to spread and grow at.
    var callRate: Int
    /// Bytes per second, per connection, to spread and grow at.
    var byteRate: Int
    var crowdedDialWait: Duration
    var idleTimeout: Duration

    init(_ options: ChannelOptions) {
        max = Swift.max(options.maxQUICConnections, 1)
        min = Swift.min(Swift.max(options.minQUICConnections, 1), max)
        callRate = Swift.max(options.quicConnectionCallRate, 1)
        byteRate = Swift.max(options.quicConnectionByteRate, 1)
        crowdedDialWait = Swift.max(options.quicCrowdedDialWait, .zero)
        idleTimeout = Swift.max(options.quicConnectionIdleTimeout, .milliseconds(1))
    }
}

/// Whether `calls` in flight, each making one round trip of `rttMicros` at a time, could make round
/// trips faster than `callRate` a second, with at least `busyCalls` of them. An unmeasured round
/// trip counts as the shortest.
func crowded(calls: Int, rttMicros: Int, callRate: Int) -> Bool {
    // The arithmetic saturates instead of overflowing.
    let (scaled, overflow) = calls.multipliedReportingOverflow(by: 1_000_000)
    let (allowed, overflow2) = callRate.multipliedReportingOverflow(by: Swift.max(rttMicros, 1))
    return calls >= busyCalls && (overflow ? Int.max : scaled) >= (overflow2 ? Int.max : allowed)
}

/// The connections of one channel generation: its own, and those the pool added.
final class ConnectionPool: Sendable {
    /// One connection of the pool and the calls on it.
    final class Member: Sendable {
        let connection: Channel.Connection
        /// One of the pool's minimum, which never closes for being idle; the generation's own too.
        let pinned: Bool
        /// Calls in flight on the connection.
        let calls = Atomic(0)
        /// Streaming calls in flight on the connection, which crowd it.
        let streams = Atomic(0)
        /// Whether a call started since the last idle check.
        let used = Atomic(false)
        /// The bytes the connection had moved when the pool last looked.
        private let bytes: Atomic<Int>
        /// The connection's smoothed round trip in microseconds, as of when the pool last looked;
        /// 0 while unmeasured.
        private let rttMicros: Atomic<Int>

        init(_ connection: Channel.Connection, pinned: Bool) {
            self.connection = connection
            self.pinned = pinned
            let load = connection.transport.load()
            bytes = Atomic(load?.bytes ?? 0)
            rttMicros = Atomic(load.map { micros($0.smoothedRTT) } ?? 0)
        }

        var transport: any ClientConnection { connection.transport }

        /// The bytes the connection moved since this was last called, refreshing its round trip.
        func moved() -> Int {
            guard let load = transport.load() else { return 0 }
            rttMicros.store(micros(load.smoothedRTT), ordering: .relaxed)
            return Swift.max(load.bytes - bytes.exchange(load.bytes, ordering: .relaxed), 0)
        }

        /// Whether the connection's streaming calls in flight could each make a round trip faster
        /// than `callRate` allows, at its last measured round trip time.
        func crowded(_ callRate: Int) -> Bool {
            TrevRPC.crowded(
                calls: streams.load(ordering: .relaxed), rttMicros: rttMicros.load(ordering: .relaxed),
                callRate: callRate)
        }
    }

    private struct State {
        /// The connections the pool added, which it closes once they are idle or the generation
        /// ended.
        var added: [Member] = []
        /// Whether a dial, or the pause after a failed one, is under way.
        var dialing = false
        /// Whether a dial itself is under way, which crowded streaming calls wait for.
        var dialInFlight = false
        /// Calls waiting for the dial in flight to end.
        var dialWaiters: [Int: CheckedContinuation<Void, Never>] = [:]
        var nextWaiter = 0
        /// The generation ended: the pool adds no connection, and closes each it added after its
        /// last call.
        var retired = false
        /// Closes the added connections that went unused.
        var idleCheck: Task<Void, Never>?
    }

    /// The generation's own connection, which the pool never closes.
    let primary: Member
    let settings: PoolSettings
    /// Whether the pool spreads calls at all: only over a transport that reports its load.
    let spreads: Bool
    /// Dials another connection to the server.
    private let dial: @Sendable () async throws -> Channel.Connection
    private let load: Load
    private let state = Mutex(State())

    /// A pool whose generation's connection is `primary`, which dials more with `dial`; `clock`, the
    /// milliseconds the rates are measured in, is for tests.
    init(
        primary: Channel.Connection, settings: PoolSettings, clock: (@Sendable () -> Int)? = nil,
        dial: @escaping @Sendable () async throws -> Channel.Connection
    ) {
        self.primary = Member(primary, pinned: true)
        self.settings = settings
        spreads = settings.max > 1 && primary.transport.load() != nil
        self.dial = dial
        load = Load(clock: clock)
    }

    /// The pool's connections, the generation's own first.
    var connections: [Channel.Connection] {
        [primary.connection] + state.withLock { $0.added.map(\.connection) }
    }

    /// Dials the rest of the pool's minimum in parallel, and returns once each was added or failed;
    /// a call dials one that failed again later.
    func fillMinimum() async {
        guard spreads, settings.min > 1 else { return }
        await withTaskGroup(of: Channel.Connection?.self) { group in
            for _ in 1..<settings.min {
                group.addTask { try? await self.dial() }
            }
            for await connection in group {
                if let connection { add(connection) }
            }
        }
    }

    /// Picks the connection for a new call and counts the call against it, until the lease is
    /// released: the one with the fewest calls in flight while the pool keeps more than one
    /// connection, reaches its call or byte rate, or finds its own connection crowded, and the
    /// generation's own otherwise. Dials another one when the pool is below its minimum, or when
    /// every connection carries one of those rates and is busy, or is crowded. A `streaming` call
    /// that finds every connection crowded waits for such dials, up to `crowdedDialWait` in all,
    /// since it stays where it starts. A call with a datagram flow, `primaryOnly`, always goes to the
    /// generation's own connection, whose datagrams the channel reports.
    func place(streaming: Bool, primaryOnly: Bool) async -> ConnectionLease {
        guard spreads else { return lease(primary, streaming: streaming) }
        let rates = load.record { moved() }
        if primaryOnly { return lease(primary, streaming: streaming) }
        let started = ContinuousClock.now
        let deadline = started + settings.crowdedDialWait
        while true {
            let mayWait = streaming && ContinuousClock.now < deadline
            if let lease = pick(rates, streaming: streaming, mayWait: mayWait) { return lease }
            await waitForDial(until: deadline)
        }
    }

    private func lease(_ member: Member, streaming: Bool) -> ConnectionLease {
        member.calls.add(1, ordering: .acquiringAndReleasing)
        if streaming { member.streams.add(1, ordering: .relaxed) }
        member.used.store(true, ordering: .relaxed)
        return ConnectionLease(pool: self, member: member, streaming: streaming)
    }

    /// Picks as `place` describes, or returns `nil` when a call that `mayWait` should wait for the
    /// connection being dialed instead.
    private func pick(_ rates: Rates, streaming: Bool, mayWait: Bool) -> ConnectionLease? {
        let picked = state.withLock { state -> (lease: ConnectionLease?, grow: Bool) in
            // A connection that closed under its calls is forgotten; the calls on it fail with it.
            state.added.removeAll { !$0.transport.isOpen }
            let spread = settings.min > 1 || reaches(rates, 1) || primary.crowded(settings.callRate)
            var member = primary
            var least = primary.calls.load(ordering: .relaxed)
            if spread {
                for candidate in state.added {
                    let calls = candidate.calls.load(ordering: .relaxed)
                    if calls < least {
                        member = candidate
                        least = calls
                    }
                }
            }
            let open = state.added.count + 1
            // A streaming call finds even the connection with the fewest calls crowded.
            let crowded = streaming && spread && open < settings.max && member.crowded(settings.callRate)
            if crowded && mayWait {
                let grow = startDial(&state)
                if state.dialInFlight { return (nil, grow) }
            }
            // Counted under the lock, so that an idle connection is never retired under a new call.
            let lease = lease(member, streaming: streaming)
            let busy = least >= busyCalls && open < settings.max && reaches(rates, open)
            let grow = (open < settings.min || busy || crowded) && startDial(&state)
            return (lease, grow)
        }
        if picked.grow { runDial() }
        return picked.lease
    }

    /// Whether `rates` reach the call or byte rate for each of `connections`.
    private func reaches(_ rates: Rates, _ connections: Int) -> Bool {
        rates.calls >= saturated(settings.callRate, times: connections)
            || rates.bytes >= saturated(settings.byteRate, times: connections)
    }

    /// The bytes every connection moved since this was last called.
    private func moved() -> Int {
        let added = state.withLock { $0.added }
        return ([primary] + added).reduce(0) { $0 &+ $1.moved() }
    }

    // MARK: Growing

    /// Claims the next dial, unless one is under way or the pool may not add a connection now, and
    /// returns whether the caller should run it.
    private func startDial(_ state: inout State) -> Bool {
        guard !state.dialing, !state.retired else { return false }
        state.dialing = true
        state.dialInFlight = true
        return true
    }

    /// Dials another connection in the background.
    private func runDial() {
        Task { [weak self, dial] in
            let connection = try? await dial()
            guard let self else {
                connection?.transport.close()
                return
            }
            if let connection { self.add(connection) }
            let waiters = self.state.withLock { state in
                state.dialInFlight = false
                // Cleared before the calls waiting for this dial look again, so that they can dial
                // the next connection if they find every one crowded still.
                if connection != nil { state.dialing = false }
                defer { state.dialWaiters = [:] }
                return state.dialWaiters.values
            }
            for waiter in waiters { waiter.resume() }
            guard connection == nil else { return }
            try? await Task.sleep(for: dialRetry)
            self.state.withLock { $0.dialing = false }
        }
    }

    /// Waits until the dial in flight ends, or until `deadline`.
    func waitForDial(until deadline: ContinuousClock.Instant) async {
        await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
            let id = state.withLock { state -> Int? in
                guard state.dialInFlight else { return nil }
                state.nextWaiter += 1
                state.dialWaiters[state.nextWaiter] = continuation
                return state.nextWaiter
            }
            guard let id else {
                continuation.resume()
                return
            }
            Task { [weak self] in
                try? await Task.sleep(until: deadline, clock: .continuous)
                self?.state.withLock { $0.dialWaiters.removeValue(forKey: id) }?.resume()
            }
        }
    }

    /// Adds a connection the pool dialed, or closes it if the pool is full or retired. A dial that
    /// fell back to another transport adds nothing.
    private func add(_ connection: Channel.Connection) {
        let added = state.withLock { state -> Bool in
            let open = state.added.count + 1
            guard !state.retired, open < settings.max, connection.transport.kind == primary.transport.kind else {
                return false
            }
            state.added.append(Member(connection, pinned: open < settings.min))
            if state.idleCheck == nil {
                state.idleCheck = Task { [weak self, idleTimeout = settings.idleTimeout] in
                    while true {
                        do {
                            try await Task.sleep(for: idleTimeout)
                        } catch {
                            return
                        }
                        guard let self else { return }
                        self.closeIdle()
                    }
                }
            }
            return true
        }
        if !added { connection.transport.close() }
    }

    /// Closes the added connections no call used since the last check.
    private func closeIdle() {
        let idle = state.withLock { state -> [Member] in
            var idle: [Member] = []
            state.added.removeAll { member in
                let used = member.used.exchange(false, ordering: .relaxed)
                guard !member.pinned, !used, member.calls.load(ordering: .acquiring) == 0 else { return false }
                idle.append(member)
                return true
            }
            return idle
        }
        for member in idle { member.transport.close() }
    }

    // MARK: Ending

    /// A call released its connection: once the generation ended, a connection the pool added
    /// closes after its last call.
    fileprivate func released(_ member: Member) {
        guard member !== primary else { return }
        let close = state.withLock { state -> Bool in
            guard state.retired, member.calls.load(ordering: .acquiring) == 0 else { return false }
            let count = state.added.count
            state.added.removeAll { $0 === member }
            return state.added.count < count
        }
        if close { member.transport.close() }
    }

    /// Ends the generation: no call picks the added connections any more, and each closes after its
    /// last call.
    func retire() {
        let (idle, task, waiters) = state.withLock { state in
            state.retired = true
            var idle: [Member] = []
            state.added.removeAll { member in
                guard member.calls.load(ordering: .acquiring) == 0 else { return false }
                idle.append(member)
                return true
            }
            defer {
                state.idleCheck = nil
                state.dialWaiters = [:]
            }
            return (idle, state.idleCheck, Array(state.dialWaiters.values))
        }
        task?.cancel()
        for waiter in waiters { waiter.resume() }
        for member in idle { member.transport.close() }
    }

    /// Closes every connection now; their calls fail.
    func close() {
        retire()
        let added = state.withLock { state in
            defer { state.added = [] }
            return state.added
        }
        primary.transport.close()
        for member in added { member.transport.close() }
    }

    deinit {
        state.withLock { $0.idleCheck }?.cancel()
    }
}

/// A call's place on one of its pool's connections, counted against it until released.
final class ConnectionLease: Sendable {
    let connection: Channel.Connection
    private let pool: ConnectionPool
    private let member: ConnectionPool.Member
    private let streaming: Bool
    private let released = Atomic(false)

    fileprivate init(pool: ConnectionPool, member: ConnectionPool.Member, streaming: Bool) {
        self.pool = pool
        self.member = member
        self.streaming = streaming
        connection = member.connection
    }

    /// Uncounts the call; only the first release counts.
    func release() {
        guard !released.exchange(true, ordering: .acquiringAndReleasing) else { return }
        if streaming { member.streams.subtract(1, ordering: .relaxed) }
        if member.calls.subtract(1, ordering: .acquiringAndReleasing).newValue == 0 {
            pool.released(member)
        }
    }

    deinit {
        release()
    }
}

/// How fast a pool starts calls and moves bytes, for the whole pool, over the last window.
struct Rates: Sendable, Hashable {
    var calls: Int
    var bytes: Int
}

/// Measures a pool's rates over windows of at least `rateWindowMillis`. Every call counts itself,
/// and the call that finds the window over turns it into rates.
struct Load: ~Copyable, Sendable {
    /// Milliseconds since some start.
    private let clock: @Sendable () -> Int
    /// When the current window started, in `clock`'s milliseconds.
    private let windowStart: Atomic<Int>
    /// The calls started in the current window.
    private let windowCalls = Atomic(0)
    /// Over the last window that ended: calls started per second.
    private let calls = Atomic(0)
    /// Over the last window that ended: bytes moved per second.
    private let bytes = Atomic(0)

    /// Measures by `clock`, the milliseconds since the pool started by default.
    init(clock: (@Sendable () -> Int)? = nil) {
        let epoch = ContinuousClock.now
        let clock =
            clock ?? {
                let (seconds, attoseconds) = (ContinuousClock.now - epoch).components
                return Int(seconds) * 1000 + Int(attoseconds / 1_000_000_000_000_000)
            }
        self.clock = clock
        windowStart = Atomic(clock())
    }

    /// Counts a call started now and returns the rates. `moved` returns the bytes the pool's
    /// connections moved since it was last asked; it runs once per window.
    func record(_ moved: () -> Int) -> Rates {
        record(atMillis: clock(), moved)
    }

    func record(atMillis now: Int, _ moved: () -> Int) -> Rates {
        windowCalls.add(1, ordering: .relaxed)
        let start = windowStart.load(ordering: .relaxed)
        let elapsed = now - start
        // A window that a pause stretched out yields low rates, which the next window corrects.
        if elapsed >= rateWindowMillis
            && windowStart.compareExchange(expected: start, desired: now, ordering: .relaxed).exchanged
        {
            let count = windowCalls.exchange(0, ordering: .relaxed)
            self.calls.store(perSecond(count, elapsed), ordering: .relaxed)
            self.bytes.store(perSecond(moved(), elapsed), ordering: .relaxed)
        }
        return Rates(calls: calls.load(ordering: .relaxed), bytes: bytes.load(ordering: .relaxed))
    }

    private func perSecond(_ count: Int, _ millis: Int) -> Int {
        let (scaled, overflow) = count.multipliedReportingOverflow(by: 1000)
        return overflow ? Int.max : scaled / millis
    }
}

/// `rate` times `count`, or `Int.max` when that overflows.
func saturated(_ rate: Int, times count: Int) -> Int {
    let (product, overflow) = rate.multipliedReportingOverflow(by: count)
    return overflow ? .max : product
}

/// `duration` in whole microseconds, 0 for none.
private func micros(_ duration: Duration?) -> Int {
    guard let duration else { return 0 }
    let (seconds, attoseconds) = duration.components
    let (whole, overflow) = Int(seconds).multipliedReportingOverflow(by: 1_000_000)
    return overflow ? Int.max : whole + Int(attoseconds / 1_000_000_000_000)
}
