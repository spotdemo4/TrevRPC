// What the load-benchmark workers count, on fake calls in virtual time, ported from the Python
// client's tests where they check the same contract. Every suite has a time limit, and the fakes'
// waits end once their task is cancelled, so a test that hangs fails with its name instead of
// stalling the run.

import Synchronization
import TestSupport
import Testing
import TrevRPC

@testable import TrevRPCInterop

/// An operation that does what a test says.
final class ScriptedOperation: BenchOperation {
    let body: (Int, inout Moments) async throws -> Int
    private(set) var runs = 0

    init(_ body: @escaping (Int, inout Moments) async throws -> Int) {
        self.body = body
    }

    func run(_ moments: inout Moments) async throws -> Int {
        defer { runs += 1 }
        return try await body(runs, &moments)
    }
}

func frame(_ index: UInt64, due: Int64, size: Int) -> Frame {
    var frame = Frame()
    frame.index = index
    frame.dueUnixUs = due
    frame.payload = .init(repeating: 0x78, count: size)
    return frame
}

@Suite(.timeLimit(.minutes(1))) struct OperationLoopTests {
    @Test func countsTheOperationsThatFinishInsideTheWindow() async {
        let fake = FakeClock(start: 100)
        let operation = ScriptedOperation { _, _ in
            fake.advance(0.3)
            return 1
        }
        var result = WorkerResult()
        await OperationLoop(operation: operation, clock: fake.clock).work(into: &result, start: 101, end: 102)
        // Operations end at 100.3, 100.6, 100.9, 101.2, 101.5, 101.8 and 102.1; the last starts
        // before the end of the window, and no other does.
        #expect(operation.runs == 7)
        #expect(result.latencies.count == 3)
        #expect(result.messages == 3)
        #expect(result.latencies.allSatisfy { abs($0 - 0.3) < 1e-9 })
    }

    @Test func countsTheMessagesOfOperationsLongerThanTheWindowAsTheyMove() async {
        let fake = FakeClock(start: 100)
        let operation = ScriptedOperation { _, moments in
            for _ in 0..<4 {
                fake.advance(0.4)
                moments.moved()
            }
            return 4
        }
        var timeline = Timeline(start: 101, duration: 0.9, bucketMillis: 500)
        var result = WorkerResult(timeline: timeline)
        await OperationLoop(operation: operation, clock: fake.clock).work(into: &result, start: 101, end: 101.9)
        // The first operation moves its messages at 100.4, 100.8, 101.2 and 101.6, and ends inside
        // the window; the second moves none there, and ends after it.
        #expect(result.latencies.count == 1)
        #expect(result.messages == 2)
        timeline.msgs = [1, 1]
        #expect(result.timeline == timeline)
    }

    @Test func messagesOfAFailedOperationDoNotCount() async {
        let fake = FakeClock(start: 100)
        let operation = ScriptedOperation { run, moments in
            if run == 0 {
                fake.advance(0.1)
                moments.moved()
                moments.moved()
                throw RPCError(.unavailable, "connection lost")
            }
            fake.advance(10)
            return 1
        }
        var result = WorkerResult()
        await OperationLoop(operation: operation, clock: fake.clock).work(into: &result, start: 100, end: 105)
        #expect(result.errors == 1)
        #expect(result.messages == 0)
        #expect(result.latencies.isEmpty)
    }

    @Test func unreliableOperationsCountWhatTheyLostInsideTheWindow() async {
        final class Lossy: BenchOperation {
            let fake: FakeClock
            var lost: Int? = 3
            init(_ fake: FakeClock) { self.fake = fake }
            func run(_ moments: inout Moments) async throws -> Int {
                fake.advance(0.6)
                return 7
            }
        }
        let fake = FakeClock(start: 100)
        var result = WorkerResult()
        await OperationLoop(operation: Lossy(fake), clock: fake.clock).work(into: &result, start: 100.5, end: 101.5)
        // Operations end at 100.6, 101.2 and 101.8.
        #expect(result.lost == 6)
        #expect(result.messages == 14)
    }

    @Test func aFailedRoundTripClosesTheStreamAndTheNextOpensAnother() async {
        let fake = FakeClock(start: 100)
        let calls = Calls { number in
            FakeBidi { request, _ in
                fake.advance(0.25)
                return ([response(request.message)], number == 0)
            }
        }
        let operation = BidiOperation(payload: RepeatPayload(size: 4)) { calls.next() }
        var result = WorkerResult()
        await OperationLoop(operation: operation, clock: fake.clock).work(into: &result, start: 100, end: 101)
        // The first stream answers once and then fails; the second answers the rest.
        #expect(calls.all.count == 2)
        #expect(calls.all[0].inbox.isCancelled)
        #expect(result.errors == 1)
        #expect(result.messages == 3)
    }
}

@Suite(.timeLimit(.minutes(1))) struct PacedTests {
    /// Virtual time that waits, before it moves, for the receiver to take every echo so far.
    func clock(_ calls: Calls<FakeBidi>) -> FakeClock {
        FakeClock(start: 100) {
            if let call = calls.all.last { await call.inbox.drained() }
        }
    }

    @Test func countsTheEchoesOfTheMessagesScheduledInTheWindowAndLosesTheRest() async {
        // The echo of message 8 never comes back.
        let calls = Calls { _ in
            FakeBidi { request, _ in
                (pacedSequence(request.message) == 8 ? [] : [response(request.message)], false)
            }
        }
        let fake = clock(calls)
        var timeline = Timeline(start: 100.55, duration: 1, bucketMillis: 500)
        var result = WorkerResult(timeline: timeline)
        let workload = PacedWorkload(
            start: { calls.next() }, payload: RepeatPayload(size: 8), interval: 0.1, clock: fake.clock)
        await workload.work(into: &result, start: 100.55, end: 101.55)
        // Messages 6 to 15 are scheduled inside the window.
        #expect(calls.all.count == 1)
        #expect(result.messages == 9)
        #expect(result.lost == 1)
        #expect(result.errors == 0)
        #expect(result.latencies.count == 9)
        #expect(result.latencies.allSatisfy { $0 <= pacedDeadline })
        // Echoes arrive when they are sent: 6, 7, 9 and 10 in the first half second of the window,
        // 11 to 15 in the second.
        timeline.msgs = [4, 5]
        #expect(result.timeline == timeline)
        // Sending goes on until the deadline of the last message of the window.
        #expect(calls.all[0].requests == 21)
    }

    @Test func aFailedStreamLosesTheMessagesItHeldAndThoseWhileItWasDown() async {
        // The first stream fails after the echo of message 7.
        let calls = Calls { number in
            FakeBidi { request, _ in
                ([response(request.message)], number == 0 && pacedSequence(request.message) == 7)
            }
        }
        let fake = clock(calls)
        var result = WorkerResult()
        let workload = PacedWorkload(
            start: { calls.next() }, payload: RepeatPayload(size: 8), interval: 0.1, clock: fake.clock)
        await workload.work(into: &result, start: 100.55, end: 101.55)
        // 6 and 7 come back on the first stream; 8, due as it failed, is lost; 9 to 15 come back on
        // the second.
        #expect(calls.all.count == 2)
        #expect(result.errors == 1)
        #expect(result.messages == 9)
        #expect(result.lost == 1)
    }

    @Test func aStreamThatFailsWhileTheReceiverWaitsIsAnError() async {
        // The first stream fails instead of echoing message 7. The clock let the time move to its
        // send only once the receiver was waiting, so the failure goes straight to the receiver.
        let calls = Calls { number in
            FakeBidi { request, _ in
                let fail = number == 0 && pacedSequence(request.message) == 7
                return (fail ? [] : [response(request.message)], fail)
            }
        }
        let fake = clock(calls)
        var result = WorkerResult()
        let workload = PacedWorkload(
            start: { calls.next() }, payload: RepeatPayload(size: 8), interval: 0.1, clock: fake.clock)
        await workload.work(into: &result, start: 100.55, end: 101.55)
        // 6 comes back on the first stream; 7 is lost with it, and so is 8, due as it failed; 9 to
        // 15 come back on the second.
        #expect(calls.all.count == 2)
        #expect(result.errors == 1)
        #expect(result.messages == 8)
        #expect(result.lost == 2)
    }

    @Test func anEchoWithoutANumberFailsTheStream() async {
        let calls = Calls { number in
            // A failure behind the garbage, so that the stream holds nothing more for the receiver.
            FakeBidi { request, _ in ([response(number == 0 ? "garbage" : request.message)], number == 0) }
        }
        let fake = clock(calls)
        var result = WorkerResult()
        let workload = PacedWorkload(
            start: { calls.next() }, payload: RepeatPayload(size: 8), interval: 0.1, clock: fake.clock)
        await workload.work(into: &result, start: 100, end: 100.5)
        #expect(calls.all.count == 2)
        #expect(result.errors == 1)
    }
}

@Suite(.timeLimit(.minutes(1))) struct BurstTests {
    @Test func countsOnlyTheTimeInBursts() async {
        let fake = FakeClock(start: 100)
        let calls = Calls { _ in FakeBidi.echo { fake.advance(0.01) } }
        var result = WorkerResult()
        let workload = BurstWorkload(
            start: { calls.next() }, payload: RepeatPayload(size: 4), count: 5, pause: 0.5, clock: fake.clock)
        await workload.work(into: &result, start: 100, end: 102)
        // Bursts of 50 ms start at 100, 100.55, 101.1 and 101.65; the pause after the last would
        // outlast the window.
        #expect(calls.all.count == 1)
        #expect(calls.all[0].requests == 4)
        #expect(result.operations == 4)
        #expect(result.messages == 20)
        #expect(abs(result.busy - 0.2) < 1e-9)
        let latencies = result.latencies.map { ($0 * 1000).rounded() }
        #expect(latencies == Array(repeating: [10.0, 20, 30, 40, 50], count: 4).flatMap { $0 })
        #expect(calls.all[0].inbox.isCancelled)
    }

    @Test func aWrongEchoFailsTheBurstAndTheNextOpensAnotherStream() async {
        let fake = FakeClock(start: 100)
        // The first stream echoes its second request with the first's index.
        let calls = Calls { number in
            FakeBidi(onReceive: { fake.advance(0.01) }) { request, sent in
                let index = number == 0 && sent == 1 ? 0 : sent
                return (
                    (0..<Int(request.count)).map { _ in response(request.message, index: UInt32(index)) }, false
                )
            }
        }
        var result = WorkerResult()
        let workload = BurstWorkload(
            start: { calls.next() }, payload: RepeatPayload(size: 4), count: 2, pause: 0.3, clock: fake.clock)
        await workload.work(into: &result, start: 100, end: 101)
        #expect(calls.all.count == 2)
        #expect(calls.all[0].inbox.isCancelled)
        #expect(result.errors == 1)
        // The second stream numbers its requests from 0 again.
        #expect(result.operations >= 1)
    }

    @Test func aStreamThatEndsInsideABurstIsAnError() async {
        let fake = FakeClock(start: 100)
        let calls = Calls { number in
            FakeBidi { request, sent in
                number == 0 ? ([response(request.message, index: 0)], true) : ([], false)
            }
        }
        var result = WorkerResult()
        let workload = BurstWorkload(
            start: { calls.next() }, payload: RepeatPayload(size: 4), count: 3, pause: 2, clock: fake.clock)
        await workload.work(into: &result, start: 100, end: 101)
        #expect(result.errors == 1)
        #expect(result.messages == 0)
    }
}

@Suite(.timeLimit(.minutes(1))) struct LiveTests {
    let size = 4

    /// Runs a live worker over `calls` until the second call took what it was given, then cancels
    /// it, as the run does after the grace period.
    func run(
        _ calls: Calls<FakeResponses<Frame>>, request: LiveRequest? = nil, start: Double = 100, end: Double = 101
    ) async -> WorkerResult {
        let fake = FakeClock(start: 100, blockAbove: 0.01)
        var plain = LiveRequest()
        plain.size = UInt32(size)
        plain.rate = 100
        let request = request ?? plain
        let workload = LiveWorkload(
            start: { _ in calls.next() }, request: request, rate: request.rate, clock: fake.clock,
            wall: { Int64((fake.now * 1e6).rounded()) })
        let task = Task {
            var result = WorkerResult()
            await workload.work(into: &result, start: start, end: end)
            return result
        }
        await calls.opened(2)?.inbox.drained()
        task.cancel()
        return await task.value
    }

    @Test func aFailedCallCountsAnErrorAndTheNextCallGoesOn() async {
        let calls = Calls { number in
            let call = FakeResponses<Frame>()
            call.inbox.push(.message(frame(0, due: 100_000_000, size: size)))
            if number == 0 {
                call.inbox.push(.message(frame(1, due: 100_010_000, size: size)))
                call.inbox.push(.failure(RPCError(.unavailable, "connection lost")))
            }
            return call
        }
        let result = await run(calls)
        #expect(calls.all.count == 2)
        #expect(calls.all[1].inbox.isCancelled)
        #expect(result.errors == 1)
        #expect(result.messages == 3)
        #expect(!result.latencies.isEmpty)
    }

    @Test func aFrameOfTheWrongSizeFailsTheCall() async {
        let calls = Calls { number in
            let call = FakeResponses<Frame>()
            if number == 0 {
                call.inbox.push(.message(frame(0, due: 100_000_000, size: size - 1)))
            }
            return call
        }
        let result = await run(calls)
        #expect(result.errors == 1)
        #expect(result.messages == 0)
        #expect(calls.all[0].inbox.isCancelled)
    }

    @Test func aCallThatEndsByItselfIsAnError() async {
        let calls = Calls { number in
            let call = FakeResponses<Frame>()
            if number == 0 {
                call.inbox.push(.message(frame(0, due: 100_000_000, size: size)))
                call.inbox.push(.end)
            }
            return call
        }
        let result = await run(calls)
        #expect(result.errors == 1)
        #expect(result.messages == 1)
    }

    /// A video call of groups of 4 frames, 4-byte delta frames and 16-byte keyframes, at 100 frames
    /// a second.
    var videoRequest: LiveRequest {
        var request = LiveRequest()
        request.size = UInt32(size)
        request.rate = 100
        request.gop = 4
        request.keyframeSize = 16
        return request
    }

    @Test func videoFramesCountOnceTheyCanBeDecodedAndKeyframesReportTheirLatency() async {
        // The frames due at 99.90 s, 99.91 s and so on, in groups of four, of which 5 and 7 never
        // arrive, all received at 100.00 s, when the call fails. Every frame that did can be
        // decoded: 6 depends on the keyframe 4 only.
        let calls = Calls { number in
            let call = FakeResponses<Frame>()
            if number == 0 {
                for index: UInt64 in [0, 1, 2, 3, 4, 6] {
                    let key = index % 4 == 0
                    call.inbox.push(
                        .message(frame(index, due: 99_900_000 + Int64(index) * 10_000, size: key ? 16 : 4)))
                }
                call.inbox.push(.failure(RPCError(.unavailable, "connection lost")))
            }
            return call
        }
        let result = await run(calls, request: videoRequest, start: 99.9, end: 100.9)
        #expect(result.errors == 1)
        #expect(result.messages == 6)
        // The keyframes 0 and 4 arrived, 100 ms and 60 ms after they were due. The keyframe 8, due
        // at 99.98 s before the call failed, did not, and counts until then, 20 ms.
        #expect(result.keyframes.count == 3)
        #expect(result.keyframes.map { ($0 * 1000).rounded() } == [100, 60, 20])
        #expect(result.keyframesLost == 1)
    }

    @Test func aKeyframeOfTheDeltaFramesSizeFailsTheCall() async {
        let calls = Calls { number in
            let call = FakeResponses<Frame>()
            if number == 0 {
                call.inbox.push(.message(frame(0, due: 100_000_000, size: size)))
            }
            return call
        }
        let result = await run(calls, request: videoRequest)
        #expect(result.errors == 1)
        #expect(result.messages == 0)
        #expect(calls.all[0].inbox.isCancelled)
    }

    @Test func aDeltaFrameOfTheKeyframesSizeFailsTheCall() async {
        let calls = Calls { number in
            let call = FakeResponses<Frame>()
            if number == 0 {
                call.inbox.push(.message(frame(0, due: 100_000_000, size: 16)))
                call.inbox.push(.message(frame(1, due: 100_010_000, size: 16)))
            }
            return call
        }
        let result = await run(calls, request: videoRequest)
        #expect(result.errors == 1)
        #expect(result.messages == 1)
    }
}

/// A server stream that always has a response ready, as a fast bulk call read ahead does: its
/// receive never waits, and fails only once its task is cancelled, as a call's receive does.
final class EndlessResponses: BenchResponses {
    /// Opens on the second receive, which the reader calls only once it has taken the first
    /// response, so that a test cancelling it then knows a response was counted.
    let answered = Latch()
    private let receives = Atomic(0)
    private let cancelled = Atomic(false)

    var isCancelled: Bool { cancelled.load(ordering: .relaxed) }

    func receive() async throws -> EchoResponse? {
        if receives.add(1, ordering: .relaxed).newValue == 2 { answered.open() }
        if Task.isCancelled { throw RPCError(.cancelled, "call cancelled") }
        return response("b")
    }

    func cancel() {
        cancelled.store(true, ordering: .relaxed)
    }
}

@Suite(.timeLimit(.minutes(1))) struct BulkTests {
    @Test func endsWhenCancelledThoughResponsesNeverStop() async {
        let call = EndlessResponses()
        let count = BulkCount()
        let task = Task { await runBulk({ call }, count: count, clock: FakeClock().clock) }
        await call.answered.wait()
        task.cancel()
        await task.value
        #expect(count.responses > 0)
        #expect(call.isCancelled)
    }

    @Test func startsAnotherCallWheneverOneEndsOrFails() async {
        let calls = Calls { number in
            let call = FakeResponses<EchoResponse>()
            call.inbox.push(.message(response("b")))
            call.inbox.push(.message(response("b")))
            call.inbox.push(number == 0 ? .end : .failure(RPCError(.unavailable, "connection lost")))
            return call
        }
        let count = BulkCount()
        let task = Task { await runBulk({ calls.next() }, count: count, clock: FakeClock().clock) }
        _ = await calls.opened(3)
        task.cancel()
        await task.value
        #expect(count.responses >= 4)
    }
}

/// A workload that counts an error, waits until its task is cancelled, then counts a message.
struct StuckWorkload: BenchWorkload {
    func work(into result: inout WorkerResult, start: Double, end: Double) async {
        result.errors = 7
        await waitUntilCancelled()
        result.messages = 1
    }
}

@Suite(.timeLimit(.minutes(1))) struct RunWorkersTests {
    @Test func cancelsTheWorkersStillRunningAfterTheGracePeriodAndKeepsWhatTheyCounted()
        async
    {
        let fake = FakeClock(start: 101)
        let results = await Bench.runWorkers(2, timeline: nil, start: 100, end: 101, clock: fake.clock) { index in
            index == 0
                ? StuckWorkload() as any BenchWorkload
                : OperationLoop(
                    operation: ScriptedOperation { _, _ in throw RPCError(.unavailable, "") }, clock: fake.clock)
        }
        #expect(results.count == 2)
        #expect(results[0].errors == 7)
        #expect(results[0].messages == 1)
        // The grace period moved the virtual time past the window, which ended the other worker.
        #expect(results[1].messages == 0)
        #expect(fake.now >= 101 + benchGrace)
    }

    @Test func eachWorkerStartsWithTheTimeline() async {
        let fake = FakeClock(start: 100)
        let timeline = Timeline(start: 100, duration: 1, bucketMillis: 100)
        let results = await Bench.runWorkers(3, timeline: timeline, start: 100, end: 101, clock: fake.clock) { _ in
            OperationLoop(
                operation: ScriptedOperation { _, _ in
                    fake.advance(2)
                    return 1
                }, clock: fake.clock)
        }
        #expect(results.count == 3)
        #expect(results.allSatisfy { $0.timeline?.msgs.count == 10 })
    }
}

@Suite(.timeLimit(.minutes(1))) struct FakeTests {
    @Test func fakeClockMovesOnlyOnSleepsAndAdvances() async {
        let fake = FakeClock(start: 5)
        #expect(fake.now == 5)
        await fake.clock.sleep(0.25)
        fake.advance(1)
        #expect(fake.now == 6.25)
        await fake.clock.sleep(-1)
        #expect(fake.now == 6.25)
    }

    @Test func fakeClockBlocksLongSleepsUntilCancelled() async {
        let fake = FakeClock(start: 0, blockAbove: 1)
        let task = Task { await fake.clock.sleep(2) }
        task.cancel()
        await task.value
        #expect(fake.now == 0)
    }

    @Test func fakeClockSettlesBeforeItMoves() async {
        let (entered, settled) = (Latch(), Latch())
        let fake = FakeClock(start: 0) {
            entered.open()
            await settled.wait()
        }
        let sleeper = Task { await fake.clock.sleep(1) }
        await entered.wait()
        #expect(fake.now == 0)
        settled.open()
        await sleeper.value
        #expect(fake.now == 1)
    }

    @Test func inboxDeliversInOrderAndKeepsItsEnd() async throws {
        let inbox = Inbox<Int>()
        inbox.push(.message(1))
        inbox.push(.message(2))
        inbox.push(.end)
        let received = [try await inbox.pop(), try await inbox.pop(), try await inbox.pop(), try await inbox.pop()]
        #expect(received == [1, 2, nil, nil])
    }

    @Test func inboxKeepsItsFailure() async {
        let inbox = Inbox<Int>()
        inbox.push(.failure(RPCError(.unavailable, "gone")))
        for _ in 0..<2 {
            await #expect(throws: RPCError.self) { try await inbox.pop() }
        }
    }

    @Test func inboxKeepsAFailureHandedToAWaitingReceiver() async {
        let inbox = Inbox<Int>()
        let receiver = Task { try await inbox.pop() }
        // Drained once the receiver waits.
        await inbox.drained()
        inbox.push(.failure(RPCError(.unavailable, "gone")))
        let result = await receiver.result
        #expect(throws: RPCError.self) { try result.get() }
        // The call ended, so nothing more is coming, and later receives fail too.
        await inbox.drained()
        await #expect(throws: RPCError.self) { try await inbox.pop() }
    }

    @Test func cancellingTheReceivingTaskCancelsTheInbox() async {
        let inbox = Inbox<Int>()
        let task = Task { try await inbox.pop() }
        await inbox.drained()
        task.cancel()
        let result = await task.result
        #expect(throws: RPCError.self) { try result.get() }
        #expect(inbox.isCancelled)
    }

    @Test func inboxIsDrainedOnceTheReceiverAsksAgain() async throws {
        let inbox = Inbox<Int>()
        inbox.push(.message(1))
        let receiver = Task { () throws -> [Int?] in [try await inbox.pop(), try await inbox.pop()] }
        await inbox.drained()
        inbox.push(.end)
        let received = try await receiver.value
        #expect(received == [1, nil])
    }

    @Test func fakeBidiEchoesWithTheRequestsNumber() async throws {
        let call = FakeBidi.echo()
        try await call.send(request("a", count: 2))
        try await call.send(request("b"))
        await call.closeSend()
        var received: [String] = []
        while let response = try await call.receive() {
            received.append("\(response.message)\(response.index)")
        }
        #expect(received == ["a0", "a0", "b1"])
        #expect(call.requests == 2)
        call.cancel()
        await #expect(throws: RPCError.self) { try await call.send(request("c")) }
    }

    @Test func fakeBidiFailsWhenItsServerSaysSo() async throws {
        let call = FakeBidi { request, _ in ([response(request.message)], true) }
        try await call.send(request("a"))
        let first = try await call.receive()
        #expect(first?.message == "a")
        await #expect(throws: RPCError.self) { try await call.receive() }
    }

    @Test func callsAreMadeInOrderAndWaitedFor() async {
        let calls = Calls { $0 * 10 }
        let waiter = Task { await calls.opened(2) }
        #expect(calls.next() == 0)
        #expect(calls.next() == 10)
        #expect(await waiter.value == 10)
        #expect(calls.all == [0, 10])
    }
}
