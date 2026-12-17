// The order a flow delivers its datagram messages in, when one arrives while the call opens the
// flow and its held messages are being delivered.

import Foundation
import SwiftProtobuf
import Synchronization
import Testing

@testable import TrevRPC

/// A call that records the datagram messages delivered to it, and holds the first delivery until the
/// test lets it go.
private final class RecordingOwner: FlowOwner {
    private struct State {
        var delivered: [[UInt8]] = []
        var deliveries = 0
        var decoded = 0
    }

    private let state = Mutex(State())
    /// Opens when the first delivery has begun.
    let firstBegan = DispatchSemaphore(value: 0)
    /// The first delivery returns once this opens.
    let releaseFirst = DispatchSemaphore(value: 0)
    /// Opens when a second delivery begins.
    let secondBegan = DispatchSemaphore(value: 0)

    var delivered: [[UInt8]] { state.withLock { $0.delivered } }
    var decoded: Int { state.withLock { $0.decoded } }

    func decodeFlowMessage(_ frame: Frame) throws(RPCError) -> [UInt8] {
        state.withLock { $0.decoded += 1 }
        return frame.payload
    }

    func deliverDatagramMessages(_ messages: [[UInt8]], timings: [MessageTiming]?) {
        let delivery = state.withLock { state -> Int in
            state.deliveries += 1
            return state.deliveries
        }
        if delivery == 1 {
            firstBegan.signal()
            releaseFirst.wait()
        } else if delivery == 2 {
            secondBegan.signal()
        }
        // Recorded when the delivery ends, as the call's queue takes them.
        state.withLock { $0.delivered += messages }
    }

    func deliverStreamMessage(_ message: [UInt8], timing: MessageTiming?) async -> Bool { true }

    func fail(_ error: RPCError) {}
}

@Suite(.timeLimit(.minutes(1)))
struct FlowOrderTests {
    // Synchronous, as it blocks on semaphores, which Apple's platforms don't allow in async code.
    @Test func aDatagramArrivingWhileTheHeldOnesAreDeliveredComesAfterThem() throws {
        let owner = RecordingOwner()
        let table = FlowTable(FakeFlows())
        let flow = try #require(
            table.open(owner: owner, sendsDatagrams: false, sendsStreams: false, receives: true, maxFrameSize: 1024))
        table.receiveDatagram(encodeDatagram(flow: flow.id, frame: messageFrame("held")))
        #expect(owner.decoded == 1)

        // The call opens the flow, which delivers the held message and stays in that delivery.
        let opening = Thread { flow.open() }
        opening.start()
        owner.firstBegan.wait()
        // A datagram arrives meanwhile, on another thread.
        let arrived = DispatchSemaphore(value: 0)
        let arriving = Thread {
            table.receiveDatagram(encodeDatagram(flow: flow.id, frame: messageFrame("later")))
            arrived.signal()
        }
        arriving.start()
        // Its delivery waits for the flow's lock, which the held delivery holds: it cannot begin
        // until that returns. Without the lock it begins at once, ahead of the held one. The wait is
        // bounded only so that the fixed code, where it never begins, goes on.
        let overtook = owner.secondBegan.wait(timeout: .now() + 1) == .success
        #expect(!overtook)
        owner.releaseFirst.signal()
        arrived.wait()
        let order = owner.delivered.map { try? Text(serializedBytes: $0).value }
        #expect(order == ["held", "later"])
    }
}
