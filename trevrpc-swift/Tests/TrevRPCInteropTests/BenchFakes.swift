// Stand-ins for the clock and the calls the load-benchmark workers use, so that tests decide when
// time passes and what the server answers.

import Synchronization
import TestSupport
import TrevRPC

@testable import TrevRPCInterop

/// Virtual time: it moves only when a sleep or a test moves it. A sleep of more than `blockAbove`
/// seconds instead waits until its task is cancelled, as a deadline far in the future does.
final class FakeClock: Sendable {
    private let time: Mutex<Double>
    let blockAbove: Double
    /// Runs before a sleep moves the time, so that what the time must not overtake catches up.
    let settle: @Sendable () async -> Void

    init(start: Double = 100, blockAbove: Double = .infinity, settle: @escaping @Sendable () async -> Void = {}) {
        time = Mutex(start)
        self.blockAbove = blockAbove
        self.settle = settle
    }

    var now: Double { time.withLock { $0 } }

    func advance(_ seconds: Double) {
        time.withLock { $0 += seconds }
    }

    var clock: BenchClock {
        BenchClock(
            now: { self.now },
            sleep: { seconds in
                if seconds > self.blockAbove {
                    await waitUntilCancelled()
                    return
                }
                await self.settle()
                if seconds > 0 { self.advance(seconds) }
                await Task.yield()
            })
    }
}

/// Returns once the task is cancelled.
func waitUntilCancelled() async {
    let latch = Latch()
    await withTaskCancellationHandler {
        await latch.wait()
    } onCancel: {
        latch.open()
    }
}

/// Tasks waiting until something guarded by their owner's lock happens, each with what it waits
/// for. Kept in that lock's state, so that a task checks and parks under the same lock that whoever
/// wakes it takes.
struct Waiters<Condition> {
    private var nextTicket = 0
    private var parked: [Int: (condition: Condition, continuation: CheckedContinuation<Void, Never>)] = [:]

    /// A ticket for a wait that has yet to park.
    mutating func ticket() -> Int {
        defer { nextTicket += 1 }
        return nextTicket
    }

    /// Keeps `continuation` under `ticket` until it is taken, unless the task is already cancelled.
    /// Returns whether it kept it.
    mutating func park(_ ticket: Int, until condition: Condition, _ continuation: CheckedContinuation<Void, Never>)
        -> Bool
    {
        // Under the lock, so that a cancellation either comes before this check or finds the
        // continuation parked.
        if Task.isCancelled { return false }
        parked[ticket] = (condition, continuation)
        return true
    }

    /// Takes back the continuation parked under `ticket`, if no one woke it yet.
    mutating func take(_ ticket: Int) -> CheckedContinuation<Void, Never>? {
        parked.removeValue(forKey: ticket)?.continuation
    }

    /// Takes the continuations whose condition `met` says happened.
    mutating func take(where met: (Condition) -> Bool) -> [CheckedContinuation<Void, Never>] {
        let ready = parked.filter { met($0.value.condition) }
        for ticket in ready.keys { parked[ticket] = nil }
        return ready.values.map(\.continuation)
    }
}

/// Waits until whoever `park` hands the continuation to resumes it, or the task is cancelled, so
/// that a test's time limit ends a wait that never would. `park` returns false when the wait is
/// already over; `unpark` takes the continuation back, if no one resumed it yet.
func waitUnlessCancelled(
    park: (CheckedContinuation<Void, Never>) -> Bool,
    unpark: @Sendable () -> CheckedContinuation<Void, Never>?
) async {
    await withTaskCancellationHandler {
        await withCheckedContinuation { continuation in
            if !park(continuation) { continuation.resume() }
        }
    } onCancel: {
        unpark()?.resume()
    }
}

/// A waitable queue of what a fake call receives: messages, then its end or a failure.
final class Inbox<Message: Sendable>: Sendable {
    enum Item: Sendable {
        case message(Message)
        case end
        case failure(RPCError)
    }

    private struct State {
        var items: [Item] = []
        var waiter: CheckedContinuation<Item, Never>?
        var cancelled = false
        var drainWaiters = Waiters<Void>()

        /// Whether the call ended, and so takes nothing more.
        var ended: Bool {
            if cancelled { return true }
            switch items.last {
            case .end?, .failure?: return true
            case .message?, nil: return false
            }
        }

        /// Whether every message was taken and the receiver came back for more, or the call ended,
        /// which delivers nothing after its end.
        var drained: Bool {
            if cancelled { return true }
            switch items.first {
            case .message?: return false
            case .end?, .failure?: return true
            case nil: return waiter != nil
            }
        }

        mutating func takeDrainWaiters() -> [CheckedContinuation<Void, Never>] {
            drained ? drainWaiters.take { true } : []
        }
    }

    private let state = Mutex(State())

    /// Delivers `item`, unless the call already ended.
    func push(_ item: Item) {
        let (waiter, drainWaiters) = state.withLock {
            state -> (CheckedContinuation<Item, Never>?, [CheckedContinuation<Void, Never>]) in
            if state.ended { return (nil, []) }
            let waiter = state.waiter
            state.waiter = nil
            // The end or a failure stays, for every later receive, even when the waiting receiver
            // takes it now.
            if case .message = item, waiter != nil {} else { state.items.append(item) }
            return (waiter, state.takeDrainWaiters())
        }
        waiter?.resume(returning: item)
        for drainWaiter in drainWaiters { drainWaiter.resume() }
    }

    /// Fails the waiting receive and every later one, as a cancelled call does.
    func cancel() {
        let (waiter, drainWaiters) = state.withLock { state in
            state.cancelled = true
            defer { state.waiter = nil }
            return (state.waiter, state.takeDrainWaiters())
        }
        waiter?.resume(returning: .failure(RPCError(.cancelled, "call cancelled")))
        for drainWaiter in drainWaiters { drainWaiter.resume() }
    }

    /// Waits until the receiver took every message pushed so far and asked for the next, or the
    /// call ended, or the task is cancelled.
    func drained() async {
        let ticket = state.withLock { $0.drainWaiters.ticket() }
        await waitUnlessCancelled { continuation in
            state.withLock { state in
                !state.drained && state.drainWaiters.park(ticket, until: (), continuation)
            }
        } unpark: {
            self.state.withLock { $0.drainWaiters.take(ticket) }
        }
    }

    var isCancelled: Bool { state.withLock { $0.cancelled } }

    /// The next item; a cancelled inbox fails, and cancelling the task cancels the inbox.
    func pop() async throws(RPCError) -> Message? {
        let item = await withTaskCancellationHandler {
            await withCheckedContinuation { (continuation: CheckedContinuation<Item, Never>) in
                let (ready, drainWaiters) = state.withLock { state -> (Item?, [CheckedContinuation<Void, Never>]) in
                    if state.cancelled { return (.failure(RPCError(.cancelled, "call cancelled")), []) }
                    if !state.items.isEmpty {
                        let item = state.items.removeFirst()
                        // The end or a failure stays, for every later receive.
                        if case .message = item {} else { state.items.insert(item, at: 0) }
                        return (item, state.takeDrainWaiters())
                    }
                    state.waiter = continuation
                    return (nil, state.takeDrainWaiters())
                }
                for drainWaiter in drainWaiters { drainWaiter.resume() }
                if let ready { continuation.resume(returning: ready) }
            }
        } onCancel: {
            self.cancel()
        }
        switch item {
        case .message(let message): return message
        case .end: return nil
        case .failure(let error): throw error
        }
    }
}

/// A bidirectional Echo call whose server answers each request with what `respond` returns, and
/// then, if `respond` says so, fails the call.
final class FakeBidi: BenchBidi {
    let inbox = Inbox<EchoResponse>()
    private let respond: @Sendable (EchoRequest, Int) -> (responses: [EchoResponse], fail: Bool)
    private let onReceive: @Sendable () -> Void
    /// The requests sent, and whether the server failed the call.
    private let sent = Mutex((count: 0, failed: false))

    /// `onReceive` runs as each response is received, as the time a response takes to arrive.
    init(
        onReceive: @escaping @Sendable () -> Void = {},
        respond: @escaping @Sendable (EchoRequest, Int) -> (responses: [EchoResponse], fail: Bool)
    ) {
        self.onReceive = onReceive
        self.respond = respond
    }

    /// Echoes `count` (at least one) copies of each request, indexed by the request's number.
    static func echo(onReceive: @escaping @Sendable () -> Void = {}) -> FakeBidi {
        FakeBidi(onReceive: onReceive) { request, number in
            let copies = max(Int(request.count), 1)
            return ((0..<copies).map { _ in response(request.message, index: UInt32(number)) }, false)
        }
    }

    var requests: Int { sent.withLock { $0.count } }

    /// Fails once the call was cancelled or failed, as a call's send does.
    func send(_ request: EchoRequest) async throws {
        if inbox.isCancelled { throw RPCError(.cancelled, "call cancelled") }
        let number = try sent.withLock { sent throws(RPCError) in
            if sent.failed { throw RPCError(.unavailable, "connection lost") }
            defer { sent.count += 1 }
            return sent.count
        }
        let (responses, fail) = respond(request, number)
        for response in responses { inbox.push(.message(response)) }
        if fail {
            sent.withLock { $0.failed = true }
            inbox.push(.failure(RPCError(.unavailable, "connection lost")))
        }
    }

    func receive() async throws -> EchoResponse? {
        let response = try await inbox.pop()
        if response != nil { onReceive() }
        return response
    }

    func closeSend() async { inbox.push(.end) }

    func cancel() { inbox.cancel() }
}

func response(_ message: String, index: UInt32 = 0) -> EchoResponse {
    var response = EchoResponse()
    response.message = message
    response.index = index
    return response
}

/// A server-streaming call that receives what a test pushes into its inbox.
final class FakeResponses<Response: Sendable>: BenchResponses {
    let inbox = Inbox<Response>()

    func receive() async throws -> Response? { try await inbox.pop() }

    func cancel() { inbox.cancel() }
}

/// Hands out the fake calls a workload opens, one after another, and counts them.
final class Calls<Call: Sendable>: Sendable {
    private struct State {
        var made: [Call] = []
        var waiters = Waiters<Int>()
    }

    private let state = Mutex(State())
    private let make: @Sendable (Int) -> Call

    init(_ make: @escaping @Sendable (Int) -> Call) {
        self.make = make
    }

    func next() -> Call {
        let (call, ready) = state.withLock { state in
            let call = make(state.made.count)
            state.made.append(call)
            let count = state.made.count
            return (call, state.waiters.take { $0 <= count })
        }
        for waiter in ready { waiter.resume() }
        return call
    }

    var all: [Call] { state.withLock { $0.made } }

    /// Waits until `count` calls were made, and returns the last of them, or nil if the task is
    /// cancelled first.
    func opened(_ count: Int) async -> Call? {
        let ticket = state.withLock { $0.waiters.ticket() }
        await waitUnlessCancelled { continuation in
            state.withLock { state in
                state.made.count < count && state.waiters.park(ticket, until: count, continuation)
            }
        } unpark: {
            self.state.withLock { $0.waiters.take(ticket) }
        }
        let made = all
        return made.count >= count ? made[count - 1] : nil
    }
}
