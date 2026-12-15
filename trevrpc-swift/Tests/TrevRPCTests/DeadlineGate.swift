// Deadlines that pass when a test says so, rather than on the clock: a channel's
// ChannelOptions.deadlineSleep waits on the gate.

import Synchronization
import Testing

/// Holds every deadline sleep until `pass()`, and lets through at once those that start after.
/// A sleep whose task is cancelled throws `CancellationError`, as `Task.sleep` does.
final class DeadlineGate: Sendable {
    private struct State {
        var passed = false
        var next = 0
        var sleepers: [Int: CheckedContinuation<Void, any Error>] = [:]
    }

    private let state = Mutex(State())

    /// The sleeps still waiting.
    var waiting: Int { state.withLock { $0.sleepers.count } }

    /// Passes every deadline: those slept on now, and those slept on later.
    func pass() {
        let sleepers = state.withLock { state in
            state.passed = true
            defer { state.sleepers = [:] }
            return Array(state.sleepers.values)
        }
        for sleeper in sleepers { sleeper.resume() }
    }

    func sleep(until _: ContinuousClock.Instant) async throws {
        let id = state.withLock { state in
            defer { state.next += 1 }
            return state.next
        }
        try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, any Error>) in
                let now = state.withLock { state -> Result<Void, any Error>? in
                    if state.passed { return .success(()) }
                    // Cancelled before it waited: the handler found nothing to resume.
                    if Task.isCancelled { return .failure(CancellationError()) }
                    state.sleepers[id] = continuation
                    return nil
                }
                if let now { continuation.resume(with: now) }
            }
        } onCancel: {
            let sleeper = state.withLock { $0.sleepers.removeValue(forKey: id) }
            sleeper?.resume(throwing: CancellationError())
        }
    }
}

@Suite(.timeLimit(.minutes(1)))
struct DeadlineGateTests {
    @Test func aSleepWaitsUntilTheGatePasses() async throws {
        let gate = DeadlineGate()
        let sleep = Task { try await gate.sleep(until: .now) }
        while gate.waiting == 0 { await Task.yield() }
        gate.pass()
        try await sleep.value
        #expect(gate.waiting == 0)
    }

    @Test func aSleepAfterTheGatePassedReturnsAtOnce() async throws {
        let gate = DeadlineGate()
        gate.pass()
        try await gate.sleep(until: .now + .seconds(3600))
    }

    @Test func aCancelledSleepThrowsAndStopsWaiting() async throws {
        let gate = DeadlineGate()
        let sleep = Task { try await gate.sleep(until: .now) }
        while gate.waiting == 0 { await Task.yield() }
        sleep.cancel()
        await #expect(throws: CancellationError.self) { try await sleep.value }
        #expect(gate.waiting == 0)
    }

    @Test func aSleepCancelledBeforeItWaitsThrows() async throws {
        let gate = DeadlineGate()
        let sleep = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            try await gate.sleep(until: .now)
        }
        await #expect(throws: CancellationError.self) { try await sleep.value }
        #expect(gate.waiting == 0)
    }
}
