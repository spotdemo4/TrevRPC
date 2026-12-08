// Connection stats over QMux over TLS: what the kernel knows about the TCP connection under the
// session, from TCP_INFO on Linux and TCP_CONNECTION_INFO on Apple platforms.

import NIOCore
import TrevRPC

#if canImport(Glibc)
    import Glibc
#elseif canImport(Darwin)
    import Darwin
#endif

/// The stats of the TCP connection of `channel`, read now with one getsockopt call on its event
/// loop. A closed socket fails the call rather than reaching another socket, and leaves only the
/// transport, as does a platform without either option.
func tcpStats(_ channel: any NIOCore.Channel) async -> ConnectionStats {
    guard let provider = channel as? any SocketOptionProvider else {
        return ConnectionStats(transport: .qmux)
    }
    #if os(Linux)
        guard
            let info = try? await provider.unsafeGetSocketOption(
                level: SocketOptionLevel(IPPROTO_TCP), name: SocketOptionName(TCP_INFO)
            ).get() as LinuxTCPInfo
        else {
            return ConnectionStats(transport: .qmux)
        }
        return parseTCPInfo(info.bytes)
    #elseif canImport(Darwin)
        guard let info = try? await provider.getTCPConnectionInfo().get() else {
            return ConnectionStats(transport: .qmux)
        }
        return tcpConnectionInfoStats(
            srtt: info.tcpi_srtt, rttcur: info.tcpi_rttcur, rttvar: info.tcpi_rttvar, sndCwnd: info.tcpi_snd_cwnd,
            txbytes: info.tcpi_txbytes, txpackets: info.tcpi_txpackets,
            txretransmitbytes: info.tcpi_txretransmitbytes, txretransmitpackets: info.tcpi_txretransmitpackets)
    #else
        return ConnectionStats(transport: .qmux)
    #endif
}

// MARK: Linux

/// Offsets of the fields read, in `struct tcp_info` of `linux/tcp.h`. Glibc's `tcp_info` stops at
/// `tcpi_total_retrans`, so the struct is read as bytes.
enum TCPInfoOffset {
    static let sndMSS = 16
    static let rtt = 68
    static let rttVar = 72
    static let sndCwnd = 80
    static let totalRetrans = 100
    static let segsOut = 136
    static let minRTT = 148
    static let bytesSent = 200
    static let bytesRetrans = 208
    /// The length of the struct up to `tcpi_bytes_retrans`, the last field read (Linux 4.19).
    static let length = 216
}

/// `struct tcp_info` up to the last field read. getsockopt zeroes nothing, and NIO zeroes the
/// buffer first, so the fields past the end of an older kernel's struct read 0.
struct LinuxTCPInfo: Sendable {
    var words: [27 of UInt64]

    /// The struct's bytes, as much of it as the kernel filled. A kernel with `tcpi_bytes_sent`
    /// counted at least the TLS ClientHello in it, so a 0 there means one that predates it (Linux
    /// 4.19), and the fields from it on are unknown.
    var bytes: [UInt8] {
        var bytes = withUnsafeBytes(of: words) { Array($0) }
        if tcpInfoField(bytes, TCPInfoOffset.bytesSent, as: UInt64.self) == 0 {
            bytes.removeSubrange(TCPInfoOffset.bytesSent...)
        }
        return bytes
    }
}

/// The field of type `T` at `offset` of `info`, or `nil` past its end.
private func tcpInfoField<T: FixedWidthInteger>(_ info: [UInt8], _ offset: Int, as type: T.Type) -> T? {
    guard offset + MemoryLayout<T>.size <= info.count else { return nil }
    return info.withUnsafeBytes { $0.loadUnaligned(fromByteOffset: offset, as: T.self) }
}

/// The stats in the Linux `struct tcp_info` `info`, as much of it as the kernel returned.
func parseTCPInfo(_ info: [UInt8]) -> ConnectionStats {
    func u32(_ offset: Int) -> Int? { tcpInfoField(info, offset, as: UInt32.self).map { Int($0) } }
    func u64(_ offset: Int) -> Int? { tcpInfoField(info, offset, as: UInt64.self).map { Int(clamping: $0) } }
    func micros(_ offset: Int) -> Duration? { u32(offset).map { .microseconds($0) } }

    // The kernel reports a minimum RTT of UINT32_MAX until it has a sample.
    let minRTT = tcpInfoField(info, TCPInfoOffset.minRTT, as: UInt32.self) == .max ? nil : micros(TCPInfoOffset.minRTT)
    let segments = u32(TCPInfoOffset.sndCwnd)
    let mss = u32(TCPInfoOffset.sndMSS)
    return ConnectionStats(
        transport: .qmux,
        smoothedRTT: micros(TCPInfoOffset.rtt),
        minRTT: minRTT,
        rttVariation: micros(TCPInfoOffset.rttVar),
        congestionWindow: segments.flatMap { segments in mss.map { segments * $0 } },
        bytesSent: u64(TCPInfoOffset.bytesSent),
        packetsSent: u32(TCPInfoOffset.segsOut),
        bytesLost: u64(TCPInfoOffset.bytesRetrans),
        packetsLost: u32(TCPInfoOffset.totalRetrans)
    )
}

// MARK: Apple platforms

/// The stats in the fields of a Darwin `struct tcp_connection_info`, whose RTTs are in
/// milliseconds and whose window is in bytes. It has no minimum RTT.
func tcpConnectionInfoStats(
    srtt: UInt32, rttcur: UInt32, rttvar: UInt32, sndCwnd: UInt32, txbytes: UInt64, txpackets: UInt64,
    txretransmitbytes: UInt64, txretransmitpackets: UInt64
) -> ConnectionStats {
    ConnectionStats(
        transport: .qmux,
        smoothedRTT: .milliseconds(srtt),
        latestRTT: .milliseconds(rttcur),
        rttVariation: .milliseconds(rttvar),
        congestionWindow: Int(sndCwnd),
        bytesSent: Int(clamping: txbytes),
        packetsSent: Int(clamping: txpackets),
        bytesLost: Int(clamping: txretransmitbytes),
        packetsLost: Int(clamping: txretransmitpackets)
    )
}
