package zip.trev.trevrpc.cronet

import java.net.URI

private const val HTTPS_DEFAULT_PORT = 443

/**
 * A TrevRPC server origin as [CronetRpcChannel.create] and [addTrevRpcQuicHint] accept it: an
 * `https://` origin with a host, an optional port, and no user information, path, query or fragment.
 */
internal class CronetOrigin private constructor(
    /** The host as Cronet takes it: a name, an IPv4 address, or a bracketed IPv6 address. */
    val host: String,
    /** The origin's port, 443 when the origin names none. */
    val port: Int,
    /** The URL every call posts to, `<origin>/trevrpc`. */
    val rpcUrl: String,
) {
    companion object {
        fun parse(origin: String): CronetOrigin {
            val uri = URI(origin)
            require(uri.scheme.equals("https", ignoreCase = true)) { "Cronet HTTP/3 origin must use https" }
            require(uri.rawAuthority != null && uri.host != null) { "Cronet HTTP/3 origin must include a host" }
            require(uri.rawUserInfo == null) { "Cronet HTTP/3 origin must not include user information" }
            require(uri.rawQuery == null && uri.rawFragment == null) { "Cronet HTTP/3 origin must not include a query or fragment" }
            require(uri.rawPath.isNullOrEmpty() || uri.rawPath == "/") { "Cronet HTTP/3 origin must not include a path" }
            val port = if (uri.port == -1) HTTPS_DEFAULT_PORT else uri.port
            requirePort(port) { "Cronet HTTP/3 origin port must be between 1 and 65535" }
            return CronetOrigin(uri.host, port, "https://${uri.rawAuthority}/trevrpc")
        }
    }
}

internal inline fun requirePort(
    port: Int,
    message: () -> String,
) = require(port in 1..65535, message)
