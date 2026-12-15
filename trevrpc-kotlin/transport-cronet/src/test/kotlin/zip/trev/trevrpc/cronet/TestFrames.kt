package zip.trev.trevrpc.cronet

import zip.trev.trevrpc.FrameType
import zip.trev.trevrpc.Metadata
import zip.trev.trevrpc.RpcHeaders
import zip.trev.trevrpc.RpcKind
import zip.trev.trevrpc.RpcRequest
import zip.trev.trevrpc.RpcStatus
import zip.trev.trevrpc.Status
import zip.trev.trevrpc.WireCodec
import zip.trev.trevrpc.encodeFrame

internal fun streamRequest(): RpcRequest = RpcRequest("/example.Service/Stream", kindValue = RpcKind.BIDIRECTIONAL_STREAMING.value)

internal fun messageFrame(body: ByteArray): ByteArray = encodeFrame(FrameType.MESSAGE, body)

internal fun headersFrame(metadata: Metadata = Metadata.EMPTY): ByteArray =
    encodeFrame(FrameType.HEADERS, WireCodec.encode(RpcHeaders(metadata)))

internal fun statusFrame(status: Status): ByteArray = encodeFrame(FrameType.STATUS, WireCodec.encode(RpcStatus.fromStatus(status)))
