// State behind a lock that tasks can wait on.

import Synchronization

/// State behind a lock that tasks wait on: every change made through ``withLock(_:)`` wakes every
/// waiter, which checks its condition again.
final class Guarded<State>: Sendable {
    private struct Box {
        var value: State
        var waiters: [CheckedContinuation<Void, Never>] = []
    }

    private let box: Mutex<Box>

    init(_ value: sending State) {
        box = Mutex(Box(value: value))
    }

    /// Runs `body` on the state, then wakes every waiter.
    @discardableResult
    func withLock<Result: Sendable>(_ body: (inout State) -> Result) -> Result {
        let (result, waiters) = box.withLock { box -> (Result, [CheckedContinuation<Void, Never>]) in
            let result = body(&box.value)
            defer { box.waiters = [] }
            return (result, box.waiters)
        }
        for waiter in waiters { waiter.resume() }
        return result
    }

    /// How many tasks wait on the state, for tests to tell when a task has reached its wait.
    var waiterCount: Int { box.withLock { $0.waiters.count } }

    /// Reads the state without waking anyone.
    func peek<Result: Sendable>(_ body: (State) -> Result) -> Result {
        box.withLock { body($0.value) }
    }

    /// Waits until `ready` returns a value, checking again at each change. `ready` may change the
    /// state when it returns a value, which wakes the other waiters.
    func wait<Result: Sendable>(_ ready: (inout State) -> Result?) async -> Result {
        while true {
            var result: Result?
            var woken: [CheckedContinuation<Void, Never>] = []
            await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
                let now = box.withLock { box -> Bool in
                    result = ready(&box.value)
                    if result != nil {
                        woken = box.waiters
                        box.waiters = []
                        return true
                    }
                    box.waiters.append(continuation)
                    return false
                }
                if now { continuation.resume() }
            }
            for waiter in woken { waiter.resume() }
            if let result { return result }
        }
    }
}
