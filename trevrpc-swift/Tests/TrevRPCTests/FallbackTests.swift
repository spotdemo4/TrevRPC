// FallbackDialer against dialers a test scripts: which transport wins a race, and when the
// fallback is tried.

import Synchronization
import Testing

@testable import TrevRPC

/// A dialer that connects, fails, or waits until the test releases it.
final class ScriptedDialer: Dialer {
    enum Outcome {
        case connect
        case fail(String)
        /// Waits until `release()`, then connects; a cancelled dial fails.
        case wait
        /// Waits until `release()`, then connects, cancelled or not.
        case waitIgnoringCancellation
    }

    private struct State {
        var outcome: Outcome
        var dials = 0
        var cancelled = 0
        var connections: [FakeConnection] = []
        var released = false
        var waiters: [CheckedContinuation<Void, Never>] = []
    }

    private let state: Mutex<State>

    init(_ outcome: Outcome) {
        state = Mutex(State(outcome: outcome))
    }

    var dials: Int { state.withLock { $0.dials } }
    var cancelled: Int { state.withLock { $0.cancelled } }
    var connections: [FakeConnection] { state.withLock { $0.connections } }

    func release() {
        changed { $0.released = true }
    }

    private func changed(_ body: (inout State) -> Void) {
        let waiters = state.withLock { state in
            body(&state)
            defer { state.waiters = [] }
            return state.waiters
        }
        for waiter in waiters { waiter.resume() }
    }

    /// Waits until `condition` holds of the dialer's state, checking it at each change.
    private func wait(until condition: @Sendable (State) -> Bool) async {
        while true {
            var holds = false
            await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
                holds = state.withLock { state in
                    if condition(state) { return true }
                    state.waiters.append(continuation)
                    return false
                }
                if holds { continuation.resume() }
            }
            if holds { return }
        }
    }

    func waitCancelled() async {
        await wait { $0.cancelled > 0 }
    }

    func waitDials(_ count: Int) async {
        await wait { $0.dials >= count }
    }

    func waitConnections(_ count: Int) async {
        await wait { $0.connections.count >= count }
    }

    func connect(to target: DialTarget) async throws -> any ClientConnection {
        var outcome = Outcome.connect
        changed { state in
            state.dials += 1
            outcome = state.outcome
        }
        switch outcome {
        case .connect:
            break
        case .fail(let reason):
            throw RPCError(.unavailable, reason)
        case .wait:
            await withTaskCancellationHandler {
                await wait { $0.released }
            } onCancel: {
                self.changed { state in
                    state.cancelled += 1
                    state.released = true
                }
            }
            if Task.isCancelled { throw CancellationError() }
        case .waitIgnoringCancellation:
            await wait { $0.released }
        }
        let connection = FakeConnection()
        changed { $0.connections.append(connection) }
        return connection
    }
}

let target = DialTarget(host: "localhost", port: 1, maxFrameSize: 1024)

@Suite struct FallbackTests {
    @Test func aPrimaryThatConnectsWinsWithoutTryingTheFallback() async throws {
        let primary = ScriptedDialer(.connect)
        let fallback = ScriptedDialer(.connect)
        let dialer = FallbackDialer(primary: primary, fallback: fallback, fallbackDelay: .seconds(60))
        let connection = try await dialer.connect(to: target)
        #expect(connection === primary.connections.first)
        #expect(fallback.dials == 0)
    }

    @Test func aPrimaryThatFailsStartsTheFallbackAtOnce() async throws {
        let primary = ScriptedDialer(.fail("udp blocked"))
        let fallback = ScriptedDialer(.connect)
        // A delay the test would time out on, so only the failure can start the fallback.
        let dialer = FallbackDialer(primary: primary, fallback: fallback, fallbackDelay: .seconds(60))
        let connection = try await dialer.connect(to: target)
        #expect(connection === fallback.connections.first)
    }

    @Test func aSlowPrimaryLosesToTheFallbackAfterTheDelayAndIsCancelled() async throws {
        let primary = ScriptedDialer(.wait)
        let fallback = ScriptedDialer(.connect)
        let dialer = FallbackDialer(primary: primary, fallback: fallback, fallbackDelay: .milliseconds(20))
        let connection = try await dialer.connect(to: target)
        #expect(connection === fallback.connections.first)
        // The losing dial is cancelled rather than left running.
        await primary.waitCancelled()
    }

    @Test func aLoserThatConnectsAnywayIsClosed() async throws {
        let fallback = ScriptedDialer(.connect)
        let late = ScriptedDialer(.waitIgnoringCancellation)
        // The fallback starts at once and wins; the primary waits, ignoring its cancellation.
        let dialer = FallbackDialer(primary: late, fallback: fallback, fallbackDelay: .zero)
        let connection = try await dialer.connect(to: target)
        #expect(connection === fallback.connections.first)
        late.release()
        await late.waitConnections(1)
        let loser = try #require(late.connections.first)
        await loser.waitClosed()
    }

    @Test func bothFailingFailsWithBothReasons() async throws {
        let dialer = FallbackDialer(
            primary: ScriptedDialer(.fail("udp blocked")), fallback: ScriptedDialer(.fail("tcp refused")))
        let error = await #expect(throws: RPCError.self) { try await dialer.connect(to: target) }
        #expect(error?.code == .unavailable)
        #expect(error?.message.contains("udp blocked") == true)
        #expect(error?.message.contains("tcp refused") == true)
    }

    @Test func afterTheFallbackWinsReconnectsUseItUntilTheReprobeInterval() async throws {
        let primary = ScriptedDialer(.fail("udp blocked"))
        let fallback = ScriptedDialer(.connect)
        let dialer = FallbackDialer(primary: primary, fallback: fallback, reprobeInterval: .seconds(60))
        _ = try await dialer.connect(to: target)
        _ = try await dialer.connect(to: target)
        #expect(primary.dials == 1)
        #expect(fallback.dials == 2)

        let reprobing = FallbackDialer(primary: primary, fallback: fallback, reprobeInterval: .zero)
        _ = try await reprobing.connect(to: target)
        _ = try await reprobing.connect(to: target)
        #expect(primary.dials == 3)
    }

    @Test func aCallerCancelledBeforeTheRaceDialsNothing() async throws {
        let primary = ScriptedDialer(.connect)
        let fallback = ScriptedDialer(.connect)
        let dialer = FallbackDialer(primary: primary, fallback: fallback, fallbackDelay: .zero)
        let dial = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await dialer.connect(to: target)
        }
        await #expect(throws: CancellationError.self) { _ = try await dial.value }
        #expect(primary.dials == 0)
        #expect(fallback.dials == 0)
    }

    @Test func cancellingTheRaceCancelsBothDials() async throws {
        let primary = ScriptedDialer(.wait)
        let fallback = ScriptedDialer(.wait)
        let dialer = FallbackDialer(primary: primary, fallback: fallback, fallbackDelay: .zero)
        let dial = Task { try await dialer.connect(to: target) }
        await primary.waitDials(1)
        await fallback.waitDials(1)
        dial.cancel()
        await #expect(throws: CancellationError.self) { _ = try await dial.value }
        await primary.waitCancelled()
        await fallback.waitCancelled()
    }

    @Test func aChannelOnTheFallbackReportsItsTransport() async throws {
        let fallback = QMuxKindDialer()
        let channel = try Channel(
            address: "localhost:1",
            dialer: FallbackDialer(primary: ScriptedDialer(.fail("udp blocked")), fallback: fallback))
        try await channel.connect()
        #expect(channel.transport == .qmux)
    }
}

/// Connects a connection that reports itself as QMux.
struct QMuxKindDialer: Dialer {
    final class Connection: ClientConnection {
        var kind: TransportKind { .qmux }
        var isOpen: Bool { true }
        func openStream(priority: Priority?) async throws -> any ClientStream { FakeStream() }
        func close() {}
    }

    func connect(to target: DialTarget) async throws -> any ClientConnection { Connection() }
}
