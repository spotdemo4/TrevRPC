// The priority updates of a client call: the PRIORITY_UPDATE frames that change a running call's
// priority, sent on its request stream in order with its other writes (see "Priority Updates" in
// the wire format).

/// When a call's priority updates may be written, and the one waiting to be.
///
/// A change never waits on the network: it records the latest priority as pending, and whoever
/// writes the request stream next writes it, ahead of its own data. Changes made while a write waits
/// on flow control replace the pending one, so the frame that goes out carries the latest.
struct PriorityUpdates {
    private var pending: RpcPriority?
    /// Set once the REQUEST is being written: updates go after it.
    private var open = false
    /// Set once the caller ended the requests: changes are refused from then on, and the pending one
    /// still goes out ahead of the end.
    private var closed: Bool
    /// Set once the request side ended, or is about to: nothing is written any more.
    private var ended = false

    /// Updates for a call that takes them: one that streams its requests, or a server-streaming call
    /// that holds its request side open for them.
    init(enabled: Bool) {
        closed = !enabled
    }

    /// Records a change; returns whether the call takes it.
    mutating func set(_ priority: RpcPriority) -> Bool {
        if closed || ended { return false }
        pending = priority
        return true
    }

    /// Records that the REQUEST is being written: what `take` returns now goes after it.
    mutating func opened() {
        open = true
    }

    /// Whether the caller ended the requests, or the call takes no updates.
    var isClosed: Bool { closed }

    /// Whether a change waits that may be written now.
    var writable: Bool { pending != nil && open && !ended }

    /// The PRIORITY_UPDATE frame of the pending change, which the caller writes now, or nothing when
    /// no change waits or none may be written.
    mutating func take() -> [UInt8] {
        guard writable, let priority = pending else { return [] }
        pending = nil
        return encodeFrame(.priorityUpdate, priority.encode())
    }

    /// Forgets the pending change: a replay's REQUEST carries the latest priority itself.
    mutating func drop() {
        pending = nil
    }

    /// Refuses later changes, as the caller ends the requests.
    mutating func close() {
        closed = true
    }

    /// Ends the updates without writing the pending one: the request side ends or was aborted.
    mutating func end() {
        ended = true
        pending = nil
    }
}
