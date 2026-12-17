package zip.trev.trevrpc

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.concurrent.CopyOnWriteArrayList

/**
 * A client that configures no [Compression] offers field compression without zstd-jni, which the
 * application then need not ship: these tests run a call in a class loader that has the library's
 * classes and no zstd-jni, and fail if anything asks for it.
 */
class FieldCompressionWithoutZstdTest {
    /** Loads the library's classes itself, from the classpath, and refuses zstd-jni's. */
    private class WithoutZstd(
        parent: ClassLoader,
    ) : ClassLoader(parent) {
        val refused = CopyOnWriteArrayList<String>()

        override fun loadClass(
            name: String,
            resolve: Boolean,
        ): Class<*> {
            if (name.startsWith("com.github.luben.")) {
                refused += name
                throw ClassNotFoundException(name)
            }
            if (!name.startsWith("zip.trev.trevrpc.")) return super.loadClass(name, resolve)
            synchronized(getClassLoadingLock(name)) {
                val loaded = findLoadedClass(name) ?: define(name)
                if (resolve) resolveClass(loaded)
                return loaded
            }
        }

        private fun define(name: String): Class<*> {
            val bytes =
                parent.getResourceAsStream(name.replace('.', '/') + ".class")?.use { it.readBytes() }
                    ?: throw ClassNotFoundException(name)
            return defineClass(name, bytes, 0, bytes.size)
        }
    }

    @Test
    fun `a call without compression settings field-compresses both directions and never loads zstd-jni`() {
        val loader = WithoutZstd(javaClass.classLoader)
        val probe = Class.forName(Probe::class.java.name, true, loader).getDeclaredConstructor().newInstance() as Runnable
        probe.run()
        assertEquals(emptyList<String>(), loader.refused.toList())
    }

    @Test
    fun `the probe itself passes with zstd-jni around`() {
        Probe().run()
    }

    /** A call to a scripted server through a channel with no compression, which checks what it sends and receives. */
    class Probe : Runnable {
        override fun run() =
            runBlocking<Unit> {
                val codec = MessageCodec(ByteArray::copyOf, ByteArray::copyOf, "test.Message")
                val transport = ScriptedTransport(null, StreamCompressionBudget())
                val call = Client(transport).openBidirectionalStreaming("/svc/m", codec, codec, compressStream = CompressStream.BOTH)
                check(transport.requests.single().fieldCompression) { "field compression was not offered" }
                check(transport.requests.single().streamCompression == StreamCompression.NONE) { "stream compression was offered" }
                val messages =
                    (0 until 5).map { lengthDelimited(1, "AAPL".encodeToByteArray()) + varintField(2, 1_790_000_000_000L + it * 1000L) }
                call.send(messages[0])
                transport.respond(ResponseFrame.Answer(fieldCompression = true), ResponseFrame.Headers())
                call.headers()
                messages.drop(1).forEach { call.send(it) }
                val types = transport.sent.map { it.first }
                check(types == listOf(FrameType.MESSAGE) + List(4) { FrameType.FIELD_MESSAGE }) { "requests went as $types" }
                val server = FieldDecoder()
                transport.sent.drop(1).zip(messages.drop(1)).forEach { (sent, message) ->
                    assertArrayEquals(message, server.decode(sent.second, DEFAULT_MAX_FRAME_SIZE))
                }
                val encoder = FieldEncoder()
                for (message in messages) {
                    val payload = checkNotNull(encoder.encode(message))
                    transport.respond(WireCodec.decodeResponseFrame(Frame(FrameType.FIELD_MESSAGE, payload)))
                    assertArrayEquals(message, call.receive())
                }
                call.close()
                assertTrue(transport.requests.size == 1)
            }
    }
}
