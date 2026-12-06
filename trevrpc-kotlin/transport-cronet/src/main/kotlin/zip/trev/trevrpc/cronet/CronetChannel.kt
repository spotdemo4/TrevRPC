package zip.trev.trevrpc.cronet

import zip.trev.trevrpc.ConnectionStats
import zip.trev.trevrpc.HttpProtocol
import zip.trev.trevrpc.RpcChannel

/**
 * The channel [CronetRpcChannel.create] returns: an [RpcChannel] that also tells which HTTP version
 * Cronet answered over.
 */
interface CronetChannel : RpcChannel {
    /**
     * The [HttpProtocol] of the most recent response whose headers arrived on this channel, or null
     * before any did or when Cronet reported a protocol this client does not know.
     *
     * Every call is its own Cronet stream, and Cronet can keep a stream on HTTP/3 while it opens
     * the next on HTTP/2, after a QUIC failure, say. This is therefore the latest call's protocol,
     * not a promise about the next one, and is not a connection state: read a call's own protocol
     * through [zip.trev.trevrpc.CallOptions.onProtocol] or its call object when the call matters.
     */
    val protocol: HttpProtocol?

    /**
     * A snapshot of the stats of the channel's connection, which Cronet does not expose: the
     * [ConnectionStats] carry only [protocol] as their transport, and every other field is null. It
     * is null before any response arrived, when [protocol] is null, and once the channel is closed.
     */
    fun connectionStats(): ConnectionStats?
}

/**
 * Maps the protocol Cronet negotiated for a response, `UrlResponseInfo.getNegotiatedProtocol`, to
 * an [HttpProtocol]. A bidirectional stream, which every TrevRPC call is, names HTTP/3
 * `quic/1+spdy/3` and HTTP/2 `h2` (Chromium's `cronet_bidirectional_stream_adapter.cc`). A
 * `UrlRequest` names HTTP/3 by its ALPN id, `h3` or an `h3-*` draft, so those are HTTP/3 too.
 * Anything else, such as `http/1.1` or the empty string a response without one reports, is unknown,
 * which is null.
 */
internal fun httpProtocolOf(negotiatedProtocol: String?): HttpProtocol? =
    when {
        negotiatedProtocol == null -> null
        negotiatedProtocol == "quic/1+spdy/3" -> HttpProtocol.HTTP3
        negotiatedProtocol == "h3" || negotiatedProtocol.startsWith("h3-") -> HttpProtocol.HTTP3
        negotiatedProtocol == "h2" -> HttpProtocol.HTTP2
        else -> null
    }
