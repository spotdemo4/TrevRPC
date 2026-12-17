// Method descriptors, which generated clients pass to the channel.

public import SwiftProtobuf

/// How the messages of a streamed direction travel, from the method's
/// `(trevrpc.method).request_delivery` and `response_delivery` options: in order on the call's
/// stream (`reliable`), each on a stream of its own that the sender may abandon (`droppable`), or in
/// datagrams where they fit, otherwise as `droppable` (`unreliable`).
///
/// Datagrams and message streams exist only on native QUIC. Over QMux every message travels on the
/// call's stream, reliably and in order, as the protocol does wherever they are unavailable.
public enum Delivery: Sendable, Hashable {
    case reliable
    case droppable
    case unreliable
}

/// How a method's messages may be compressed without a dictionary, from its
/// `(trevrpc.method).compression` option: per message, or also against the call's earlier
/// messages.
public enum MethodCompression: Sendable, Hashable {
    case unspecified
    case message
    case stream
}

/// How a call ranks against the other calls on its connection, with the meaning of RFC 9218's
/// urgency and incremental parameters. At one urgency, calls that are not incremental go one at a
/// time, ahead of the incremental calls, which share what is left in turns. A call without a
/// priority ranks as urgency 3, incremental.
///
/// The client sends it to the server, which schedules the response stream by it, and a streaming
/// call can change it while it runs (see ``ServerStreamingCall/setPriority(_:)``). Over QMux the
/// client schedules its own request stream by it too; swift-nio-quic has no stream priorities, so
/// over native QUIC it does not. A request message sent on a message stream can take an urgency of
/// its own with ``MessageOptions/urgency``.
public struct Priority: Sendable, Hashable {
    /// From 0, most urgent, to 7, least urgent; larger values count as 7.
    public var urgency: UInt32
    /// Whether the call's messages are useful as they arrive, so it shares bandwidth with the
    /// incremental calls of its urgency. False by default, as in RFC 9218.
    public var incremental: Bool

    public init(urgency: UInt32 = 3, incremental: Bool = false) {
        self.urgency = urgency
        self.incremental = incremental
    }

    var wire: RpcPriority {
        RpcPriority(urgency: min(urgency, 7), incremental: incremental)
    }
}

/// A method of a service: its path, kind, message types and `(trevrpc.method)` options.
public struct MethodDescriptor<Request: SwiftProtobuf.Message, Response: SwiftProtobuf.Message>: Sendable {
    /// `/<package>.<Service>/<Method>`.
    public let path: String
    public let kind: MethodKind
    public let requestDelivery: Delivery
    public let responseDelivery: Delivery
    public let compression: MethodCompression
    /// The default priority of the method's calls, which ``CallOptions/priority`` overrides.
    public let priority: Priority?
    /// Whether the request type contains a field marked `debug_redact`, directly or in a nested
    /// message, which keeps requests from compressing without a dictionary or with the stream.
    public let requestRedacted: Bool
    /// As ``requestRedacted``, for the response type.
    public let responseRedacted: Bool
    /// The descriptors of the method's proto file and of every file it imports, which a
    /// ``RequestValidator`` reads the request type's rules from. protoc-gen-trevrpc-swift sets it
    /// when one of those files is `buf/validate/validate.proto`, so that a request type has
    /// `buf.validate` rules only if its method carries descriptors.
    public let descriptorSet: DescriptorSet?

    public init(
        path: String,
        kind: MethodKind,
        requestDelivery: Delivery = .reliable,
        responseDelivery: Delivery = .reliable,
        compression: MethodCompression = .unspecified,
        priority: Priority? = nil,
        requestRedacted: Bool = false,
        responseRedacted: Bool = false,
        descriptorSet: DescriptorSet? = nil
    ) {
        self.path = path
        self.kind = kind
        self.requestDelivery = requestDelivery
        self.responseDelivery = responseDelivery
        self.compression = compression
        self.priority = priority
        self.requestRedacted = requestRedacted
        self.responseRedacted = responseRedacted
        self.descriptorSet = descriptorSet
    }
}
