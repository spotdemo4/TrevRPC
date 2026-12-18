// The early-data scenario of interop/README.md: calls EarlyDataEcho on the scenarios' channel.
//
// This client never sends 0-RTT early data: Swift's QUIC stack does not resume sessions it verifies
// with X.509 certificates and does not expose early data (see the TLS Resumption and 0-RTT section
// of wiki/Connection-Lifecycle.md). So the call goes out after the handshake, and the server must
// report that it did not run from early data. The relay's address, `--early-addr`, is accepted and
// ignored.

import TrevRPC

func earlyData(_ c: Clients) async throws {
    let client = Trevrpc_Interop_V1_EarlyDataEchoClient(c.channel)
    let trailers = Recorded<Metadata>()
    let response = try await client.unary(
        request("late"), options: CallOptions(onResponseMetadata: { trailers.append($0) }))
    try expectResponse(response, "late", 0)
    try expect([Metadata(strings: ["interop-early-data": "0"])], trailers.all, "trailers")
}
