// Racing a primary transport against a fallback, as every TrevRPC channel does: QUIC first, and a TCP
// fallback for networks that block UDP. See wiki/TCP-Fallback.md.

import Synchronization

/// Connects with `primary`, and with `fallback` too once the primary has not connected within
/// `fallbackDelay` or has failed. The first to connect wins and the other is closed. Once the
/// fallback won, reconnects use it directly until `reprobeInterval` has passed, then race again.
///
/// ```swift
/// let dialer = FallbackDialer(primary: QUICDialer(), fallback: QMuxDialer())
/// let channel = try Channel(address: "example.com:443", dialer: dialer)
/// ```
public final class FallbackDialer: Dialer {
    public let primary: any Dialer
    public let fallback: any Dialer
    public let fallbackDelay: Duration
    public let reprobeInterval: Duration
    /// When the fallback last won a race, while reconnects skip the primary.
    private let fallbackWonAt = Mutex<ContinuousClock.Instant?>(nil)

    public init(
        primary: any Dialer,
        fallback: any Dialer,
        fallbackDelay: Duration = .milliseconds(300),
        reprobeInterval: Duration = .seconds(300)
    ) {
        self.primary = primary
        self.fallback = fallback
        self.fallbackDelay = fallbackDelay
        self.reprobeInterval = reprobeInterval
    }

    public func connect(to target: DialTarget) async throws -> any ClientConnection {
        let reprobing = fallbackWonAt.withLock { wonAt -> Bool in
            guard let wonAt else { return false }
            return ContinuousClock.now - wonAt < reprobeInterval
        }
        if reprobing {
            return try await fallback.connect(to: target)
        }
        let race = Race(target: target, primary: primary, fallback: fallback)
        let (connection, fallbackWon) = try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                race.start(continuation, fallbackDelay: fallbackDelay)
            }
        } onCancel: {
            race.cancel()
        }
        fallbackWonAt.withLock { $0 = fallbackWon ? .now : nil }
        return connection
    }

    /// Connects with the primary only: a channel spreads calls only over connections of its own
    /// connection's transport, which the primary is when it spreads.
    public func connectAnother(to target: DialTarget) async throws -> any ClientConnection {
        try await primary.connectAnother(to: target)
    }
}

/// One race between a primary and a fallback dialer, whose attempts run as tasks of their own, so
/// that the race ends with its winner however long the loser takes to give up. A loser that
/// connects anyway is closed.
private final class Race: Sendable {
    typealias Outcome = (any ClientConnection, fallbackWon: Bool)

    private struct State {
        var continuation: CheckedContinuation<Outcome, any Error>?
        /// The race is decided, failed or cancelled: it starts no more attempts.
        var done = false
        var attempts = 0
        var fallbackStarted = false
        var failures: [String] = []
        var tasks: [Task<Void, Never>] = []
    }

    private let target: DialTarget
    private let primary: any Dialer
    private let fallback: any Dialer
    private let state = Mutex(State())

    init(target: DialTarget, primary: any Dialer, fallback: any Dialer) {
        self.target = target
        self.primary = primary
        self.fallback = fallback
    }

    func start(_ continuation: CheckedContinuation<Outcome, any Error>, fallbackDelay: Duration) {
        let started = state.withLock { state -> Bool in
            // A caller cancelled already, before the race began, gets no dials.
            guard !state.done else { return false }
            state.continuation = continuation
            startAttempt(&state, primary, isFallback: false)
            state.tasks.append(
                Task { [weak self] in
                    do {
                        try await Task.sleep(for: fallbackDelay)
                    } catch {
                        return
                    }
                    self?.startFallback()
                })
            return true
        }
        if !started { continuation.resume(throwing: CancellationError()) }
    }

    /// Starts an attempt with `dialer`, under the lock, so that it cannot slip past the end of the
    /// race uncancelled.
    private func startAttempt(_ state: inout State, _ dialer: any Dialer, isFallback: Bool) {
        state.attempts += 1
        if isFallback { state.fallbackStarted = true }
        state.tasks.append(
            Task { [target] in
                do {
                    let connection = try await dialer.connect(to: target)
                    self.connected(connection, isFallback: isFallback)
                } catch {
                    self.failed(error, isFallback: isFallback)
                }
            })
    }

    private func startFallback() {
        state.withLock { state in
            guard !state.done, !state.fallbackStarted else { return }
            startAttempt(&state, fallback, isFallback: true)
        }
    }

    private func connected(_ connection: any ClientConnection, isFallback: Bool) {
        let won = state.withLock { state -> (CheckedContinuation<Outcome, any Error>, [Task<Void, Never>])? in
            state.attempts -= 1
            guard !state.done, let continuation = state.continuation.take() else { return nil }
            state.done = true
            defer { state.tasks = [] }
            return (continuation, state.tasks)
        }
        guard let (continuation, tasks) = won else {
            // The race was decided already.
            connection.close()
            return
        }
        for task in tasks { task.cancel() }
        continuation.resume(returning: (connection, isFallback))
    }

    private func failed(_ error: any Error, isFallback: Bool) {
        let lost = state.withLock { state -> (CheckedContinuation<Outcome, any Error>, String)? in
            state.attempts -= 1
            guard !state.done else { return nil }
            state.failures.append("\(error)")
            // A primary that fails starts the fallback at once.
            if !state.fallbackStarted {
                startAttempt(&state, fallback, isFallback: true)
                return nil
            }
            guard state.attempts == 0, let continuation = state.continuation.take() else { return nil }
            state.done = true
            state.tasks = []
            return (continuation, state.failures.joined(separator: "; "))
        }
        if let (continuation, reasons) = lost {
            continuation.resume(throwing: RPCError(.unavailable, "transport unavailable: \(reasons)"))
        }
    }

    func cancel() {
        let (continuation, tasks) = state.withLock { state in
            state.done = true
            defer { state.tasks = [] }
            return (state.continuation.take(), state.tasks)
        }
        for task in tasks { task.cancel() }
        continuation?.resume(throwing: CancellationError())
    }
}
