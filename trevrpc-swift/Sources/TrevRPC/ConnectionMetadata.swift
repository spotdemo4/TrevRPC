// Connection metadata: request metadata a channel sets once for all its calls, such as a bearer
// token, which crosses each connection in its first calls instead of in every REQUEST.
//
// A call offers the channel's current set (`RpcRequest.connection_metadata` with its entries) until
// an ANSWER on the same connection confirms that the server stored it, and refers to it by ID after
// that. Calls on different streams reach the server in any order, so a reference only follows a
// confirmation. Replacing the set gives it a new ID, which each connection then confirms afresh. A
// call keeps the set that was current when it started, and refers to it only while it is still the
// current one: the server may have dropped a replaced set.

import Synchronization

/// One version of a channel's connection metadata.
struct ConnectionMetadataSet: Sendable, Hashable {
    var id: UInt32
    var metadata: Metadata
}

/// A channel's connection metadata, shared by its connections.
final class ConnectionMetadataSource: Sendable {
    private struct State {
        var ids: UInt32 = 0
        var current: ConnectionMetadataSet?
    }

    private let state = Mutex(State())

    init(_ metadata: Metadata) throws(RPCError) {
        try set(metadata)
    }

    var current: ConnectionMetadataSet? {
        state.withLock { $0.current }
    }

    /// Replaces the set; empty metadata removes it. Throws `INVALID_ARGUMENT` for metadata that
    /// breaks the limits of request metadata.
    func set(_ metadata: Metadata) throws(RPCError) {
        let normalized = try normalizeMetadata(metadata)
        state.withLock { state in
            guard !normalized.isEmpty else {
                state.current = nil
                return
            }
            // IDs count from 1 and wrap past 0, which means none.
            state.ids = state.ids == UInt32.max ? 1 : state.ids + 1
            state.current = ConnectionMetadataSet(id: state.ids, metadata: normalized)
        }
    }
}

/// What a connection's server confirmed it stored.
final class ConnectionMetadataState: Sendable {
    private let confirmedID = Atomic<UInt32>(0)

    /// The ID of the set an ANSWER confirmed, or 0.
    var confirmed: UInt32 {
        get { confirmedID.load(ordering: .acquiring) }
        set { confirmedID.store(newValue, ordering: .releasing) }
    }
}

/// One call's connection metadata: the set current when the call started.
struct CallConnectionMetadata: Sendable {
    private let source: ConnectionMetadataSource
    private let set: ConnectionMetadataSet?
    private var state: ConnectionMetadataState?
    private var offered: UInt32 = 0

    init(_ source: ConnectionMetadataSource) {
        self.source = source
        set = source.current
    }

    /// The REQUEST's connection_metadata on the connection whose state is `state`: a reference once
    /// the connection confirmed the call's set while it is still current, an offer otherwise.
    mutating func prepare(_ state: ConnectionMetadataState) -> ConnectionMetadataField? {
        self.state = state
        guard let set else { return nil }
        if state.confirmed == set.id && source.current == set {
            offered = 0
            return ConnectionMetadataField(id: set.id)
        }
        offered = set.id
        return ConnectionMetadataField(id: set.id, metadata: set.metadata)
    }

    /// Takes the call's ANSWER: a confirmation of the offered set counts while it is still the
    /// channel's current one, since a late confirmation of a replaced set would make calls refer to
    /// a set the server may have dropped.
    func learn(_ answer: RpcAnswer) {
        guard offered != 0, let state, answer.connectionMetadata == offered,
            source.current?.id == offered
        else {
            return
        }
        state.confirmed = offered
    }
}
