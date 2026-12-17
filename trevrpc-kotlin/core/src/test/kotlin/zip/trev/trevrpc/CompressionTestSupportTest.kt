package zip.trev.trevrpc

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.yield
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/** The signals of [MultiStreamTransport]'s streams, which the compression tests wait on. */
class CompressionTestSupportTest {
    private fun stream(): MultiStreamTransport.Stream = MultiStreamTransport(null).Stream(RpcRequest("/svc/m"))

    @Test
    fun `awaitSent returns once the stream has that many frames`() =
        runBlocking {
            val stream = stream()
            val waiting = async(start = CoroutineStart.UNDISPATCHED) { stream.awaitSent(2) }
            stream.send(byteArrayOf(1), FrameType.MESSAGE)
            yield()
            assertFalse(waiting.isCompleted, "one frame is not two")
            stream.send(byteArrayOf(2), FrameType.MESSAGE)
            waiting.await()
            // A count already reached returns at once.
            stream.awaitSent(1)
        }

    @Test
    fun `awaitFinished and awaitClosed return once the client finishes and closes`() =
        runBlocking {
            val stream = stream()
            val finished = async(start = CoroutineStart.UNDISPATCHED) { stream.awaitFinished() }
            val closed = async(start = CoroutineStart.UNDISPATCHED) { stream.awaitClosed() }
            yield()
            assertFalse(finished.isCompleted)
            assertFalse(closed.isCompleted)
            stream.finishSend()
            finished.await()
            assertFalse(closed.isCompleted, "finishing sends is not closing")
            stream.close(null)
            closed.await()
            assertTrue(stream.finished && stream.closed)
        }
}
