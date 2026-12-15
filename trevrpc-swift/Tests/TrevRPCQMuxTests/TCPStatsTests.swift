// The stats of a QMux connection: what the kernel's TCP_INFO and TCP_CONNECTION_INFO hold, and
// what a live connection reports.

import NIOCore
import NIOPosix
import TestSupport
import Testing
import TrevRPC

@testable import TrevRPCQMux

/// A Linux `struct tcp_info` of `length` bytes whose fields read hold the values below, the
/// Python client's test vector.
func tcpInfo(_ length: Int, minRTT: UInt32 = 90) -> [UInt8] {
    var info = [UInt8](repeating: 0, count: 232)
    func put<T: FixedWidthInteger>(_ offset: Int, _ value: T) {
        withUnsafeBytes(of: value) { info.replaceSubrange(offset..<offset + $0.count, with: $0) }
    }
    put(16, UInt32(1448))
    put(68, UInt32(250))
    put(72, UInt32(125))
    put(80, UInt32(10))
    put(100, UInt32(3))
    put(136, UInt32(42))
    put(148, minRTT)
    put(200, UInt64(65536))
    put(208, UInt64(4344))
    return Array(info[..<length])
}

@Suite struct TCPInfoTests {
    @Test func theHelperWritesEachFieldAtItsOffset() {
        let info = tcpInfo(216)
        let count = info.count
        #expect(count == 216)
        let mss = Array(info[16..<20])
        #expect(mss == [0xa8, 0x05, 0, 0])
        let sent = Array(info[200..<208])
        #expect(sent == [0, 0, 1, 0, 0, 0, 0, 0])
        let short = tcpInfo(144)
        let shortCount = short.count
        #expect(shortCount == 144)
    }

    @Test func everyFieldOfAKernelThatHasThem() {
        let stats = parseTCPInfo(tcpInfo(216))
        #expect(
            stats
                == ConnectionStats(
                    transport: .qmux, smoothedRTT: .microseconds(250), minRTT: .microseconds(90),
                    rttVariation: .microseconds(125), congestionWindow: 14480, bytesSent: 65536, packetsSent: 42,
                    bytesLost: 4344, packetsLost: 3))
    }

    @Test func whatAnOlderKernelsShorterStructHas() {
        // Linux 4.2 to 4.5: segments out, but no minimum RTT or bytes.
        let stats = parseTCPInfo(tcpInfo(144))
        #expect(
            stats
                == ConnectionStats(
                    transport: .qmux, smoothedRTT: .microseconds(250), rttVariation: .microseconds(125),
                    congestionWindow: 14480, packetsSent: 42, packetsLost: 3))
    }

    @Test func nothingFromNothing() {
        let stats = parseTCPInfo([])
        #expect(stats == ConnectionStats(transport: .qmux))
    }

    @Test func aMinimumRTTBeforeTheFirstSampleIsUnknown() {
        let stats = parseTCPInfo(tcpInfo(216, minRTT: .max))
        let minRTT = stats.minRTT
        #expect(minRTT == nil)
        let smoothed = stats.smoothedRTT
        #expect(smoothed == .microseconds(250))
    }

    @Test func aStructWithoutBytesSentEndsBeforeThem() {
        var info = LinuxTCPInfo(words: .init(repeating: 0))
        withUnsafeMutableBytes(of: &info.words) { words in
            let filled = tcpInfo(200)
            words.copyMemory(from: UnsafeRawBufferPointer(start: filled, count: filled.count))
        }
        let bytes = info.bytes
        let count = bytes.count
        #expect(count == 200)
        let stats = parseTCPInfo(bytes)
        let sent = stats.bytesSent
        let lost = stats.bytesLost
        let packets = stats.packetsSent
        #expect(sent == nil)
        #expect(lost == nil)
        #expect(packets == 42)
    }

    @Test func aStructWithBytesSentKeepsThemAll() {
        var info = LinuxTCPInfo(words: .init(repeating: 0))
        withUnsafeMutableBytes(of: &info.words) { words in
            let filled = tcpInfo(216)
            words.copyMemory(from: UnsafeRawBufferPointer(start: filled, count: filled.count))
        }
        let bytes = info.bytes
        #expect(bytes == tcpInfo(216))
    }

    @Test func theFieldsOfDarwinsTCPConnectionInfo() {
        let stats = tcpConnectionInfoStats(
            srtt: 25, rttcur: 30, rttvar: 5, sndCwnd: 14480, txbytes: 65536, txpackets: 42, txretransmitbytes: 4344,
            txretransmitpackets: 3)
        #expect(
            stats
                == ConnectionStats(
                    transport: .qmux, smoothedRTT: .milliseconds(25), latestRTT: .milliseconds(30),
                    rttVariation: .milliseconds(5), congestionWindow: 14480, bytesSent: 65536, packetsSent: 42,
                    bytesLost: 4344, packetsLost: 3))
    }
}

@Suite(.timeLimit(.minutes(1)))
struct TCPStatsTests {
    let certificates: TestCertificates

    init() throws {
        certificates = try TestCertificates()
    }

    @Test func aConnectionReportsWhatTheKernelKnowsUntilItCloses() async throws {
        let server = try await startTLSServer(certificates, protocols: [qmuxALPN])
        defer { server.close(promise: nil) }
        let dialer = QMuxDialer(serverName: "localhost", trustRootsPath: certificates.ca)
        let connection = try await dialer.connect(
            to: DialTarget(host: "127.0.0.1", port: server.localAddress!.port!, maxFrameSize: 1024))
        defer { connection.close() }
        let stats = await connection.connectionStats()
        let transport = stats.transport
        #expect(transport == .qmux)
        #if os(Linux)
            // TCP_INFO has every field but the latest RTT.
            let rtts = [stats.smoothedRTT, stats.minRTT, stats.rttVariation]
            #expect(rtts.allSatisfy { $0 != nil })
            let latest = stats.latestRTT
            #expect(latest == nil)
            let window = try #require(stats.congestionWindow)
            #expect(window > 0)
            // The TLS handshake was sent.
            let sent = try #require(stats.bytesSent)
            #expect(sent > 0)
            let packets = try #require(stats.packetsSent)
            #expect(packets > 0)
            // The lost counts are the kernel's retransmissions, which are not always 0 even on
            // loopback: on a loaded machine, a tail loss probe can resend a segment whose ACK was
            // merely late. The sent counts include them and the first transmissions, so a lost
            // count is below its sent count, and a lost count read from a sent count would not
            // be; and bytes resent were resent in a segment.
            let bytesLost = try #require(stats.bytesLost)
            let packetsLost = try #require(stats.packetsLost)
            #expect(bytesLost < sent)
            #expect(packetsLost < packets)
            #expect(bytesLost == 0 || packetsLost > 0)
        #endif

        connection.close()
        let closed = await connection.connectionStats()
        #expect(closed == ConnectionStats(transport: .qmux))
    }

    @Test func aClosedSocketHasOnlyItsTransport() async throws {
        let silent = Silent()
        let server = try await startSilentServer(silent)
        defer { server.close(promise: nil) }
        let channel = try await ClientBootstrap(group: .singletonMultiThreadedEventLoopGroup)
            .connect(host: "127.0.0.1", port: server.localAddress!.port!).get()
        try await channel.close()
        let stats = await tcpStats(channel)
        #expect(stats == ConnectionStats(transport: .qmux))
    }
}
