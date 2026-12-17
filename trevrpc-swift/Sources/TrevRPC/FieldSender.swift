// Field compression of one direction of a call, from its sender's side: the encoder, the gate that
// decides when zstd is worth running on its messages, and the memory it reserves from the channel's
// stream compression budget.

/// The steps in which a field sender reserves memory for what its state holds.
let fieldReservationStep = 32 * 1024

/// Decides whether zstd is worth running on a direction's field-compressed messages: a decaying
/// average of the bytes it saved on the recent messages it compressed, and a probe every so often
/// while it is off. The choice travels as the frame type, so it costs no bytes, and messages sent
/// without zstd never enter its context.
struct FieldGate {
    /// The bytes saved per message, in sixteenths, decaying by an eighth per compressed message.
    private(set) var savings = 16
    private var skipped = 0

    /// How many messages a gated direction sends without zstd before it tries it again.
    static let probeEvery = 32

    /// Whether the next message should be compressed with zstd.
    mutating func compress() -> Bool {
        if savings > 0 || skipped >= Self.probeEvery {
            skipped = 0
            return true
        }
        skipped += 1
        return false
    }

    /// Counts a message of `plain` bytes that zstd made `compressed` bytes.
    mutating func record(plain: Int, compressed: Int) {
        savings = savings - savings / 8 + (plain - compressed) * 2
    }
}

/// Field compression of one direction of a call, from its sender's side. A call's state guards it.
final class FieldSender {
    private let budget: StreamBudget
    private(set) var encoder = FieldEncoder()
    var gate = FieldGate()
    /// The payload being encoded.
    private var scratch: [UInt8] = []
    /// The largest payload the receiver takes.
    private let maxFrame: Int
    /// What the encoder's state holds, reserved from the budget in steps as it grows (see ``cover()``);
    /// given back when the direction stops.
    private var reserved: Int
    /// Set once the direction sends no more field-compressed messages: a payload came out too large to
    /// send, so the encoder's state has a message the receiver never sees, or the budget could not
    /// grow to cover what the state holds.
    private(set) var stopped = false

    /// A sender within `budget`, or `nil` when the budget has no room for its first step of memory.
    init?(budget: StreamBudget, maxFrame: Int) {
        guard budget.reserve(fieldReservationStep) else { return nil }
        self.budget = budget
        self.maxFrame = maxFrame
        reserved = fieldReservationStep
    }

    /// Whether messages may be field-compressed.
    var isActive: Bool { !stopped && !encoder.broken }

    /// Stops field compression for the rest of the direction, freeing the encoder's state and its
    /// reservation.
    func stop() {
        stopped = true
        encoder = FieldEncoder()
        scratch = []
        release()
    }

    /// Gives back what the sender reserved.
    func release() {
        budget.release(reserved)
        reserved = 0
    }

    /// Starts the encoder over, for a call replayed from its start.
    func reset() {
        encoder = FieldEncoder()
        gate = FieldGate()
    }

    /// Grows the reservation to cover what the encoder's state holds, or stops the direction when the
    /// budget cannot: the message just encoded still goes out, and the ones after it in other frames.
    private func cover() {
        var covered = reserved > 0
        while covered && reserved < encoder.held {
            if budget.reserve(fieldReservationStep) {
                reserved += fieldReservationStep
            } else {
                covered = false
            }
        }
        if !covered { stop() }
    }

    /// The FIELD_MESSAGE payload of `message`, or `nil`, changing nothing, when the direction is
    /// stopped or the encoder declines the message; the caller then sends it another way.
    func encode(_ message: [UInt8]) -> [UInt8]? {
        guard isActive else { return nil }
        scratch.removeAll(keepingCapacity: true)
        guard encoder.encode(message, into: &scratch) else { return nil }
        if scratch.count > maxFrame {
            // The receiver would refuse the frame, and has not seen the message, so the direction
            // sends no more field-compressed messages.
            stop()
            return nil
        }
        let payload = scratch
        cover()
        return payload
    }
}
