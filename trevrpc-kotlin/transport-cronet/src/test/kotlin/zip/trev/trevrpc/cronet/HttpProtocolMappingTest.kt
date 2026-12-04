package zip.trev.trevrpc.cronet

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import zip.trev.trevrpc.HttpProtocol

class HttpProtocolMappingTest {
    @Test
    fun `the name Cronet gives HTTP3 on a bidirectional stream is HTTP3`() {
        // What every TrevRPC call, a BidirectionalStream, reports over HTTP/3.
        assertEquals(HttpProtocol.HTTP3, httpProtocolOf("quic/1+spdy/3"))
    }

    @Test
    fun `h3 and its drafts are HTTP3`() {
        for (negotiated in listOf("h3", "h3-29", "h3-Q050")) {
            assertEquals(HttpProtocol.HTTP3, httpProtocolOf(negotiated), negotiated)
        }
    }

    @Test
    fun `h2 is HTTP2`() {
        assertEquals(HttpProtocol.HTTP2, httpProtocolOf("h2"))
    }

    @Test
    fun `anything else is unknown`() {
        // ALPN ids are case-sensitive, and h2c and the h3 look-alikes are different protocols.
        for (negotiated in listOf(null, "", "http/1.1", "unknown", "quic", "quic/1", "QUIC", "h2c", "H3", "H2", "h3x", "h")) {
            assertEquals(null, httpProtocolOf(negotiated), negotiated)
        }
    }
}
