package zip.trev.trevrpc.cronet

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import zip.trev.trevrpc.HttpProtocol

class HttpProtocolMappingTest {
    @Test
    fun `the negotiated protocol name maps to the HTTP version`() {
        // "quic/1+spdy/3" is what every TrevRPC call, a BidirectionalStream, reports over HTTP/3.
        // ALPN ids are case-sensitive, and h2c and the h3 look-alikes are different protocols.
        val expected =
            mapOf(
                HttpProtocol.HTTP3 to listOf("quic/1+spdy/3", "h3", "h3-29", "h3-Q050"),
                HttpProtocol.HTTP2 to listOf("h2"),
                null to listOf(null, "", "http/1.1", "unknown", "quic", "quic/1", "QUIC", "h2c", "H3", "H2", "h3x", "h"),
            )
        for ((protocol, names) in expected) {
            for (negotiated in names) {
                assertEquals(protocol, httpProtocolOf(negotiated), negotiated)
            }
        }
    }
}
