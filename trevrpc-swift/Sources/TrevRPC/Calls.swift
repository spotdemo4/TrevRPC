// The streaming calls generated clients return. Dropping one before it finished cancels it.

public import SwiftProtobuf

/// The responses of a server-streaming call, which are also an `AsyncSequence` that ends after the
/// final OK status and throws the call's ``RPCError`` otherwise, or when the iterating task is
/// cancelled, as ``receive()`` does.
public final class ServerStreamingCall<Response: SwiftProtobuf.Message>: AsyncSequence, Sendable {
    public typealias Element = Response

    let core: CallCore

    init(_ core: CallCore) {
        self.core = core
    }

    deinit {
        core.cancel()
    }

    /// The next response message, or `nil` after the final OK status.
    ///
    /// Cancelling the receiving task cancels the call, unless it already finished, and throws a
    /// `cancelled` ``RPCError`` (or the call's failure), even when responses were already read ahead:
    /// a loop that receives as fast as the server sends still stops. A finished call keeps its
    /// queued responses for a task that is not cancelled.
    public func receive() async throws(RPCError) -> Response? {
        guard let payload = try await core.receive() else { return nil }
        return try deserialize(payload)
    }

    /// The response headers, empty when the server sent none, once they, the first message or the
    /// final status arrived.
    public func headers() async throws(RPCError) -> Metadata {
        try await core.headers()
    }

    /// The final OK status, once it arrived; throws the call's error otherwise.
    public func status() async throws(RPCError) -> Status {
        try await core.status()
    }

    /// Changes the call's priority while it runs, with the meaning of ``CallOptions/priority``.
    /// The server applies it, in a priority update, to the responses it has not sent yet; priority
    /// is advisory, and a server may ignore it. Returns at once, without waiting on the network:
    /// changes made while the request stream waits on flow control go out as one, the latest.
    ///
    /// It needs ``CallOptions/priorityUpdates``, which holds the call's request side open for
    /// updates until the response ends. Without it, and once the call ended, it does nothing.
    public func setPriority(_ priority: Priority) {
        core.setPriority(priority)
    }

    /// Cancels the call unless it already finished.
    public func cancel() {
        core.cancel()
    }

    public struct AsyncIterator: AsyncIteratorProtocol {
        let call: ServerStreamingCall<Response>

        public mutating func next() async throws -> Response? {
            try await call.receive()
        }
    }

    public func makeAsyncIterator() -> AsyncIterator {
        AsyncIterator(call: self)
    }
}

/// A client-streaming call: requests sent one at a time, then one response.
public final class ClientStreamingCall<Request: SwiftProtobuf.Message, Response: SwiftProtobuf.Message>: Sendable {
    let core: CallCore
    /// Checks each request before it is sent, if the channel has a validator.
    let validate: ValidateFunc?

    init(_ core: CallCore, validate: ValidateFunc?) {
        self.core = core
        self.validate = validate
    }

    deinit {
        core.cancel()
    }

    /// Sends one request message, waiting while the transport is not ready for more: until the
    /// server's flow control lets the message through, over native QUIC. Throws the
    /// call's status once the server ended it. Sends must not overlap. A request the channel's
    /// ``ChannelOptions/validator`` rejects is not sent: this throws the validator's error, and the
    /// call goes on.
    public func send(_ request: Request) async throws(RPCError) {
        try await core.send(try encode(request, validate))
    }

    /// Sends one request message tagged with `options`, as ``send(_:)`` does: a later
    /// ``supersedeRequests(_:)`` with filters abandons the message only if one of them selects its
    /// options. Only the requests that travel on message streams keep their tag and take its
    /// ``MessageOptions/urgency``, if any, as their stream's own, instead of the call's; one that
    /// goes out as a datagram or on the call's stream ignores both.
    public func send(_ request: Request, options: MessageOptions) async throws(RPCError) {
        try await core.send(try encode(request, validate), options: options)
    }

    /// Abandons the request messages still being written on message streams, and those waiting for
    /// one, as a call whose earlier requests went stale does before it sends a newer one: their
    /// streams are reset, and the server never sees them. Only the requests of a droppable or
    /// unreliable method travel on message streams, on native QUIC, once the server accepted them;
    /// this does nothing for a request that went out as a datagram or on the call's stream, or after
    /// the request stream ended.
    ///
    /// With filters, it abandons only the messages that one of them selects by the options they were
    /// sent with (see ``send(_:options:)`` and ``SupersedeFilter``), such as the older groups of
    /// pictures with `.beforeGroup`, or the frames that no other frame needs with `.fromLayer`.
    /// Without, it abandons every one. Messages sent afterwards are not affected, except that
    /// `.beforeGroup` also drops the messages of the older groups sent afterwards (see
    /// ``SupersedeFilter/beforeGroup(_:)``): tag every message of a call that supersedes by group.
    public func supersedeRequests(_ filters: SupersedeFilter...) {
        core.supersedeRequests(filters)
    }

    /// Ends the request stream and returns the response. A task cancelled once the call finished
    /// still gets the response, as a unary call's does.
    public func closeAndReceive() async throws(RPCError) -> Response {
        await core.closeSend()
        return try deserialize(try await core.response())
    }

    /// The response headers, empty when the server sent none, once they, the response or the final
    /// status arrived.
    public func headers() async throws(RPCError) -> Metadata {
        try await core.headers()
    }

    /// The final OK status, once it arrived; throws the call's error otherwise.
    public func status() async throws(RPCError) -> Status {
        try await core.status()
    }

    /// Changes the call's priority while it runs, as ``ServerStreamingCall/setPriority(_:)`` does,
    /// but without ``CallOptions/priorityUpdates``, until the request stream is closed: the change
    /// goes out ahead of the requests sent after it, and the call's own stream sends by it where
    /// the transport schedules streams (QMux). After ``closeAndReceive()``, and once the call ended, it does
    /// nothing.
    public func setPriority(_ priority: Priority) {
        core.setPriority(priority)
    }

    /// Cancels the call unless it already finished.
    public func cancel() {
        core.cancel()
    }
}

/// A bidirectional call: requests and responses streamed independently. Its responses are also an
/// `AsyncSequence`, as a ``ServerStreamingCall``'s are.
public final class BidiStreamingCall<Request: SwiftProtobuf.Message, Response: SwiftProtobuf.Message>:
    AsyncSequence, Sendable
{
    public typealias Element = Response

    let core: CallCore
    /// Checks each request before it is sent, if the channel has a validator.
    let validate: ValidateFunc?

    init(_ core: CallCore, validate: ValidateFunc?) {
        self.core = core
        self.validate = validate
    }

    deinit {
        core.cancel()
    }

    /// Sends one request message, waiting while the transport is not ready for more: until the
    /// server's flow control lets the message through, over native QUIC. Throws the
    /// call's status once the server ended it. Sends must not overlap. A request the channel's
    /// ``ChannelOptions/validator`` rejects is not sent: this throws the validator's error, and the
    /// call goes on.
    public func send(_ request: Request) async throws(RPCError) {
        try await core.send(try encode(request, validate))
    }

    /// Sends one request message tagged with `options`, as ``send(_:)`` does: a later
    /// ``supersedeRequests(_:)`` with filters abandons the message only if one of them selects its
    /// options. Only the requests that travel on message streams keep their tag and take its
    /// ``MessageOptions/urgency``, if any, as their stream's own, instead of the call's; one that
    /// goes out as a datagram or on the call's stream ignores both.
    public func send(_ request: Request, options: MessageOptions) async throws(RPCError) {
        try await core.send(try encode(request, validate), options: options)
    }

    /// Abandons the request messages still being written on message streams, and those waiting for
    /// one, as a call whose earlier requests went stale does before it sends a newer one: their
    /// streams are reset, and the server never sees them. Only the requests of a droppable or
    /// unreliable method travel on message streams, on native QUIC, once the server accepted them;
    /// this does nothing for a request that went out as a datagram or on the call's stream, or after
    /// the request stream ended.
    ///
    /// With filters, it abandons only the messages that one of them selects by the options they were
    /// sent with (see ``send(_:options:)`` and ``SupersedeFilter``), such as the older groups of
    /// pictures with `.beforeGroup`, or the frames that no other frame needs with `.fromLayer`.
    /// Without, it abandons every one. Messages sent afterwards are not affected, except that
    /// `.beforeGroup` also drops the messages of the older groups sent afterwards (see
    /// ``SupersedeFilter/beforeGroup(_:)``): tag every message of a call that supersedes by group.
    public func supersedeRequests(_ filters: SupersedeFilter...) {
        core.supersedeRequests(filters)
    }

    /// Ends the request stream while the responses stay readable.
    public func closeSend() async {
        await core.closeSend()
    }

    /// The next response message, or `nil` after the final OK status.
    ///
    /// Cancelling the receiving task cancels the call, unless it already finished, and throws a
    /// `cancelled` ``RPCError`` (or the call's failure), even when responses were already read ahead:
    /// a loop that receives as fast as the server sends still stops. A finished call keeps its
    /// queued responses for a task that is not cancelled.
    public func receive() async throws(RPCError) -> Response? {
        guard let payload = try await core.receive() else { return nil }
        return try deserialize(payload)
    }

    /// The response headers, empty when the server sent none, once they, the first message or the
    /// final status arrived.
    public func headers() async throws(RPCError) -> Metadata {
        try await core.headers()
    }

    /// The final OK status, once it arrived; throws the call's error otherwise.
    public func status() async throws(RPCError) -> Status {
        try await core.status()
    }

    /// Changes the call's priority while it runs, as ``ServerStreamingCall/setPriority(_:)`` does,
    /// but without ``CallOptions/priorityUpdates``, until the request stream is closed: the change
    /// goes out ahead of the requests sent after it, and the call's own stream sends by it where
    /// the transport schedules streams (QMux). After ``closeSend()``, and once the call ended, it does
    /// nothing.
    public func setPriority(_ priority: Priority) {
        core.setPriority(priority)
    }

    /// Cancels the call unless it already finished.
    public func cancel() {
        core.cancel()
    }

    public struct AsyncIterator: AsyncIteratorProtocol {
        let call: BidiStreamingCall<Request, Response>

        public mutating func next() async throws -> Response? {
            try await call.receive()
        }
    }

    public func makeAsyncIterator() -> AsyncIterator {
        AsyncIterator(call: self)
    }
}
