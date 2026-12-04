package zip.trev.trevrpc

/**
 * The HTTP version one call's response arrived over, for a transport that maps calls onto HTTP.
 * Cronet uses HTTP/3 and falls back to HTTP/2 over TCP where UDP is blocked, silently and per
 * connection, so a call can tell which it got through [CallOptions.onProtocol] and the `protocol`
 * of its call object, and a channel through its latest response.
 *
 * [transportName] is the name the other runtimes and the interop scenarios use for the transport.
 */
enum class HttpProtocol(
    val transportName: String,
) {
    HTTP3("http3"),
    HTTP2("http2"),
}
