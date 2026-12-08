// Work that calls hand to their streams on the connection's event loop, batched: what calls queue
// while a batch is pending runs in that batch, so a busy connection pays one hop onto its event
// loop for many calls' writes and reads rather than one for each. A hop runs what calls queue while
// it runs too, up to `hopOperations` in all; the rest waits for the next hop, so that the event
// loop's packets, timers and ACKs run in between.

import NIOCore
import NIOQUIC
import NIOQUICHelpers
import Synchronization

/// The most operations one hop onto the event loop runs.
let hopOperations = 256

/// What a call has one of its streams do on the event loop.
enum StreamOp {
    /// Hand the stack what the pending write has room for.
    case pump
    /// Take what the stack holds for the stream.
    case read
    /// Reset the send side and stop the receive side with the cancel code, where still open.
    case close
    /// Reset the send side with `code`, unless the stack took its end already.
    case resetSend(QUICApplicationErrorCode)
    /// Stop the receive side with `code`, where still open.
    case stopSending(QUICApplicationErrorCode)
}

/// Runs the ``StreamOp``s of a connection's streams on its event loop.
final class StreamOps: Sendable {
    private struct Queued {
        let stream: QUICClientStream
        let handle: QUICStreamHandle
        let op: StreamOp
    }

    private struct State {
        var connection: QUICStreamConnection<StreamConsumer>?
        var queued: [Queued] = []
        /// The storage of the last batch, emptied, which the next batch runs from.
        var spare: [Queued] = []
        /// A batch will run what is queued.
        var scheduled = false
        /// The most operations one hop runs: `hopOperations`, but for tests.
        var hopLimit = hopOperations
        /// The hops run so far, for tests.
        var hops = 0
    }

    private let state = Mutex(State())
    /// The bytes the connection's streams handed the stack and took from it, which only the event
    /// loop adds to.
    private let moved = Atomic(0)

    init() {}

    /// The bytes the connection's streams sent and received so far.
    var bytesMoved: Int { moved.load(ordering: .relaxed) }

    /// Has each hop run at most `limit` operations, for tests.
    func setHopLimit(_ limit: Int) {
        state.withLock { $0.hopLimit = max(limit, 1) }
    }

    /// The hops run so far, and whether a hop is scheduled, for tests.
    var hopsRun: (hops: Int, scheduled: Bool) {
        state.withLock { ($0.hops, $0.scheduled) }
    }

    /// Counts `count` bytes a stream handed the stack or took from it, on the event loop.
    func count(_ count: Int) {
        moved.wrappingAdd(count, ordering: .relaxed)
    }

    /// The connection the operations run on, which the stack hands over when it makes the consumer.
    func attach(_ connection: QUICStreamConnection<StreamConsumer>) {
        state.withLock { $0.connection = connection }
    }

    /// Runs `op` on `stream`, whose stack handle is `handle`, in the connection's next batch; a
    /// stream the stack no longer has hears of it through ``QUICClientStream/gone()``.
    func run(_ op: StreamOp, on stream: QUICClientStream, handle: QUICStreamHandle) {
        let connection = state.withLock { state -> QUICStreamConnection<StreamConsumer>?? in
            state.queued.append(Queued(stream: stream, handle: handle, op: op))
            guard !state.scheduled else { return .none }
            state.scheduled = true
            return .some(state.connection)
        }
        guard case .some(let connection) = connection else { return }
        guard let connection else {
            failQueued()
            return
        }
        hop(connection)
    }

    /// Runs the next batch on the event loop, and hops again, as a task of its own, while calls
    /// queued more.
    private func hop(_ connection: QUICStreamConnection<StreamConsumer>) {
        connection.withStreams { streams in self.runBatch(&streams) }.whenComplete { result in
            switch result {
            case .success(true?):
                connection.eventLoop.execute { self.hop(connection) }
            case .success(false?):
                return
            default:
                // Without a stream table, or once the event loop shut down, the batch never ran.
                self.failQueued()
            }
        }
    }

    /// Runs what is queued, on the event loop, until nothing is or it ran `hopOperations`, and
    /// returns whether operations are left for another hop.
    private func runBatch(_ streams: inout QUICStreams<StreamConsumer>) -> Bool {
        // Two arrays take turns, the queue and the batch being run, so batches allocate nothing.
        var batch = state.withLock { state in
            state.hops += 1
            defer { state.spare = [] }
            return state.spare
        }
        var ran = 0
        while true {
            let more = state.withLock { state -> Bool? in
                if state.queued.isEmpty {
                    state.scheduled = false
                    swap(&state.spare, &batch)
                    return false
                }
                let room = state.hopLimit - ran
                if room <= 0 {
                    swap(&state.spare, &batch)
                    return true
                }
                if state.queued.count <= room {
                    swap(&batch, &state.queued)
                } else {
                    batch.append(contentsOf: state.queued[..<room])
                    state.queued.removeFirst(room)
                }
                return nil
            }
            if let more { return more }
            for queued in batch {
                let reached = streams.withStream(handle: queued.handle) { stream, _ -> Bool in
                    queued.stream.perform(queued.op, on: &stream)
                    return true
                }
                if reached == nil { queued.stream.gone() }
            }
            ran += batch.count
            batch.removeAll(keepingCapacity: true)
        }
    }

    /// Fails the streams of everything queued, which no batch will run.
    private func failQueued() {
        let queued = state.withLock { state in
            state.scheduled = false
            defer { state.queued = [] }
            return state.queued
        }
        for item in queued { item.stream.gone() }
    }
}
