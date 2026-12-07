// The Latch the dialer tests synchronize with.

import TestSupport
import Testing

@Suite(.timeLimit(.minutes(1)))
struct LatchTests {
    @Test func opensForWaitersBeforeAndAfter() async {
        let latch = Latch()
        let early = Task { await latch.wait() }
        #expect(!latch.isOpen)
        latch.open()
        await early.value
        await latch.wait()
        #expect(latch.isOpen)
    }
}
