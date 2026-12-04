@file:JvmName("QuicHints")

package zip.trev.trevrpc.cronet

import org.chromium.net.CronetEngine

/**
 * Tells Cronet that the TrevRPC server at [origin] speaks HTTP/3 on UDP port [udpPort], so the
 * engine uses QUIC from its first request to that origin.
 *
 * Without a hint, Cronet learns that a server speaks HTTP/3 only from the `Alt-Svc` header of a
 * response it got over HTTP/2. Until then, every call goes over HTTP/2 on TCP, and calls started
 * while that HTTP/2 session is open reuse it, so a long-lived stream opened early, such as a watch
 * started right after login, can stay on TCP for its whole life.
 *
 * [origin] is the origin passed to [CronetRpcChannel.create], and is validated the same way.
 * [udpPort] defaults to the origin's port (443 when it names none), which suits Go and Erlang
 * servers, whose TCP listener takes the UDP socket's port number by default; pass another port when
 * the server's UDP socket is reached on a different one. The hint takes effect only with QUIC
 * enabled ([CronetEngine.Builder.enableQuic]); where UDP is blocked, Cronet still falls back to
 * HTTP/2.
 */
@JvmOverloads
fun CronetEngine.Builder.addTrevRpcQuicHint(
    origin: String,
    udpPort: Int? = null,
): CronetEngine.Builder {
    val hint = QuicHint.of(origin, udpPort)
    return addQuicHint(hint.host, hint.port, hint.alternatePort)
}

/** The arguments of [CronetEngine.Builder.addQuicHint] for a TrevRPC origin. */
internal data class QuicHint(
    val host: String,
    val port: Int,
    val alternatePort: Int,
) {
    companion object {
        fun of(
            origin: String,
            udpPort: Int?,
        ): QuicHint {
            val parsed = CronetOrigin.parse(origin)
            val alternatePort = udpPort ?: parsed.port
            requirePort(alternatePort) { "QUIC hint UDP port must be between 1 and 65535" }
            return QuicHint(parsed.host, parsed.port, alternatePort)
        }
    }
}
