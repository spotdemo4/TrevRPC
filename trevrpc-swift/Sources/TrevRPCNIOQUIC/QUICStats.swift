// Connection stats over native QUIC, which SwiftNetwork, swift-nio-quic's QUIC implementation,
// keeps.
//
// swift-nio-quic has no API for them. SwiftNetwork's QUICConnection fills a DataTransferSnapshot
// through its ProtocolProvider SPI, the way Network.framework reads a connection's stats, but
// swift-nio-quic keeps that connection in private state. So `QUICStatsSource` finds it by
// reflection, on the path swift-nio-quic 0.9.0 stores it at: the connection channel's
// `_connection`, a `.live` SwiftNetworkQUICConnection, whose `protocolStorage` holds it under its
// `streamListenerLinkage`. Package.swift pins both packages exactly, and the transport tests check
// the path. A version that moves the connection loses the stats, which then report only the
// transport, instead of failing calls.
//
// The snapshot has the RTTs and the congestion window. SwiftNetwork counts the packets and bytes
// it sent and lost too, but in a table outside its SPI, so those stay unknown; the snapshot's
// retransmitted byte count is never counted, so it is left out as well.

import NIOCore
@_spi(Essentials) @_spi(ProtocolProvider) import SwiftNetwork
import Synchronization
import TrevRPC

/// The SwiftNetwork connection under one swift-nio-quic connection, which it reads the stats of.
final class QUICStatsSource: @unchecked Sendable {
    // @unchecked: `connection` is set in `init` and read only on `eventLoop`, the connection's,
    // where SwiftNetwork changes it.
    private weak var connection: SwiftNetwork.QUICConnection?
    private let eventLoop: any EventLoop
    /// The smoothed RTT in nanoseconds as last read, or -1 while unmeasured.
    private let smoothedRTTNanos = Atomic(-1)

    /// Finds the connection under `channel`, a swift-nio-quic connection channel. Runs on its
    /// event loop.
    init(channel: any NIOCore.Channel) {
        channel.eventLoop.preconditionInEventLoop()
        eventLoop = channel.eventLoop
        connection = Self.find(in: channel)
        // After the handshake, which took the first RTT sample, so that a channel spreading its
        // calls knows the round trip from the start.
        readRTT()
    }

    /// Whether it found the connection, for the tests that check the reflection path.
    var found: Bool {
        eventLoop.preconditionInEventLoop()
        return connection != nil
    }

    private static func find(in channel: any NIOCore.Channel) -> SwiftNetwork.QUICConnection? {
        guard let live = child(of: channel, "_connection").flatMap({ child(of: $0, "live") }),
            let storage = child(of: live, "protocolStorage") as? BaseNetworkProtocolStorage,
            let linkage = child(of: live, "streamListenerLinkage") as? BaseStreamListenerLinkage
        else {
            return nil
        }
        return storage.quicInstance(for: linkage)
    }

    /// The smoothed RTT as last read, without waiting, and has the event loop read it again.
    func smoothedRTT() -> Duration? {
        eventLoop.execute { [self] in readRTT() }
        let nanos = smoothedRTTNanos.load(ordering: .relaxed)
        return nanos < 0 ? nil : .nanoseconds(nanos)
    }

    /// Reads the smoothed RTT into the cache, on the event loop.
    private func readRTT() {
        guard let connection else { return }
        var snapshot = DataTransferSnapshot()
        connection.updateDataTransferSnapshot(flow: .allFlows, &snapshot)
        if let rtt = quicStats(snapshot).smoothedRTT {
            let (seconds, attoseconds) = rtt.components
            smoothedRTTNanos.store(Int(seconds) * 1_000_000_000 + Int(attoseconds / 1_000_000_000), ordering: .relaxed)
        }
    }

    /// The smoothed RTT as last read, for tests.
    var cachedSmoothedRTT: Duration? {
        let nanos = smoothedRTTNanos.load(ordering: .relaxed)
        return nanos < 0 ? nil : .nanoseconds(nanos)
    }

    /// The stats of the connection, read now on its event loop: only the transport once it has
    /// closed, or if it was not found.
    func read(open: Bool) async -> ConnectionStats {
        let stats = try? await eventLoop.submit { [self] () -> ConnectionStats in
            guard open, let connection else { return ConnectionStats(transport: .quic) }
            var snapshot = DataTransferSnapshot()
            connection.updateDataTransferSnapshot(flow: .allFlows, &snapshot)
            return quicStats(snapshot)
        }.get()
        return stats ?? ConnectionStats(transport: .quic)
    }
}

/// The value of the stored property `label` of `value`, or of its enum case `label`.
private func child(of value: Any, _ label: String) -> Any? {
    Mirror(reflecting: value).children.first { $0.label == label }?.value
}

/// The stats in SwiftNetwork's snapshot of a QUIC connection.
func quicStats(_ snapshot: DataTransferSnapshot) -> ConnectionStats {
    // A connection without a current path fills in nothing, and a path's window is never 0.
    guard snapshot.transportCongestionWindow > 0 else {
        return ConnectionStats(transport: .quic)
    }
    let window = Int(clamping: snapshot.transportCongestionWindow)
    // The RTTs are known once the first sample, which the handshake takes, is in; until then the
    // minimum is SwiftNetwork's invalid RTT.
    guard snapshot.transportMinimumRTT < invalidRTT else {
        return ConnectionStats(transport: .quic, congestionWindow: window)
    }
    return ConnectionStats(
        transport: .quic,
        smoothedRTT: Duration(snapshot.transportSmoothedRTT),
        minRTT: Duration(snapshot.transportMinimumRTT),
        latestRTT: Duration(snapshot.transportCurrentRTT),
        rttVariation: Duration(snapshot.transportRTTVariance),
        congestionWindow: window
    )
}

/// The minimum RTT of a SwiftNetwork path without an RTT sample (its `RTT.invalidRTT`).
let invalidRTT = NetworkDuration.seconds(UInt32.max)

extension Duration {
    init(_ duration: NetworkDuration) {
        self = .nanoseconds(duration.nanoseconds)
    }
}
