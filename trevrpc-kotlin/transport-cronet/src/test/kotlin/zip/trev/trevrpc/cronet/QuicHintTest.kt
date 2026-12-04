package zip.trev.trevrpc.cronet

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test

/**
 * The hint [addTrevRpcQuicHint] gives Cronet. `CronetEngine.Builder` needs Android's `org.json`, so
 * the Android interop tests, which build their engines with the extension, cover the call itself.
 */
class QuicHintTest {
    @Test
    fun `hint uses the origin's port for UDP by default`() {
        assertEquals(QuicHint("rpc.example.com", 8443, 8443), QuicHint.of("https://rpc.example.com:8443", null))
    }

    @Test
    fun `hint defaults an origin without a port to 443`() {
        assertEquals(QuicHint("rpc.example.com", 443, 443), QuicHint.of("https://rpc.example.com/", null))
    }

    @Test
    fun `hint takes a separate UDP port`() {
        assertEquals(QuicHint("rpc.example.com", 443, 4433), QuicHint.of("https://rpc.example.com", 4433))
    }

    @Test
    fun `hint keeps IPv6 brackets and IPv4 addresses`() {
        assertEquals(QuicHint("[::1]", 4433, 4433), QuicHint.of("https://[::1]:4433", null))
        assertEquals(QuicHint("127.0.0.1", 443, 443), QuicHint.of("https://127.0.0.1", null))
    }

    @Test
    fun `hint rejects what the channel rejects and out-of-range ports`() {
        for (origin in listOf(
            "http://rpc.example.com",
            "https://rpc.example.com/api",
            "https://user@rpc.example.com",
            "https://rpc.example.com?x=1",
            "https://rpc.example.com#x",
            "rpc.example.com",
            "https://rpc.example.com:0",
            "https://rpc.example.com:65536",
        )) {
            assertThrows(IllegalArgumentException::class.java, { CronetOrigin.parse(origin) }, origin)
            assertThrows(IllegalArgumentException::class.java, { QuicHint.of(origin, null) }, origin)
        }
        for (udpPort in listOf(0, -1, 65536)) {
            assertThrows(IllegalArgumentException::class.java, { QuicHint.of("https://rpc.example.com", udpPort) }, "$udpPort")
        }
    }

    @Test
    fun `origin keeps its authority in the RPC URL`() {
        assertEquals("https://rpc.example.com:8443/trevrpc", CronetOrigin.parse("https://rpc.example.com:8443").rpcUrl)
        assertEquals("https://[::1]/trevrpc", CronetOrigin.parse("https://[::1]/").rpcUrl)
    }
}
