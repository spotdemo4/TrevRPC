// The streaming calls generated clients return. Dropping one before it finished cancels it.

public import SwiftProtobuf

/// The responses of a server-streaming call, which are also an `AsyncSequence` that ends after the
/// final OK status and throws the call's ``RPCError`` otherwise.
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

    init(_ core: CallCore) {
        self.core = core
    }

    deinit {
        core.cancel()
    }

    /// Sends one request message, waiting while the transport is not ready for more (see
    /// ``ClientStream/write(_:end:)``: over TrevRPCNIOQUIC it does not wait yet). Throws the
    /// call's status once the server ended it. Sends must not overlap.
    public func send(_ request: Request) async throws(RPCError) {
        try await core.send(try serialize(request))
    }

    /// Ends the request stream and returns the response.
    public func closeAndReceive() async throws(RPCError) -> Response {
        await core.closeSend()
        _ = try await core.status()
        guard let payload = try await core.receive() else {
            throw RPCError(.internal, "OK status without a response message")
        }
        return try deserialize(payload)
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

    init(_ core: CallCore) {
        self.core = core
    }

    deinit {
        core.cancel()
    }

    /// Sends one request message, waiting while the transport is not ready for more (see
    /// ``ClientStream/write(_:end:)``: over TrevRPCNIOQUIC it does not wait yet). Throws the
    /// call's status once the server ended it. Sends must not overlap.
    public func send(_ request: Request) async throws(RPCError) {
        try await core.send(try serialize(request))
    }

    /// Ends the request stream while the responses stay readable.
    public func closeSend() async {
        await core.closeSend()
    }

    /// The next response message, or `nil` after the final OK status.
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
