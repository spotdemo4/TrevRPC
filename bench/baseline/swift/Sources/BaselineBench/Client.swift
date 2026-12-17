// The gRPC client and the scenario workers: grpc-swift 2 over its HTTP/2 transport for swift-nio
// (HTTP2ClientTransport.Posix), with its defaults except where the README says otherwise.

import Foundation
import GRPCCore
import GRPCNIOTransportHTTP2
import NIOCore

typealias EchoRequest = Trevrpc_Interop_V1_EchoRequest
typealias EchoResponse = Trevrpc_Interop_V1_EchoResponse
typealias EchoClient = Trevrpc_Interop_V1_Echo.Client<HTTP2ClientTransport.Posix>

/// How long the client waits for its connection before it gives up.
let connectTimeout = Duration.seconds(10)

/// Why the bench failed at run time.
struct BenchFailure: Error, CustomStringConvertible {
    var description: String
}

/// Connects, runs the warmup and the measured window, and returns the result line. Every worker
/// shares one GRPCClient, whose transport keeps one HTTP/2 connection to the one address.
func runBench(_ config: BenchConfig) async throws -> JSON {
    let counter = WireCounter()
    let transport = try makeTransport(config, counter: counter)
    return try await withGRPCClient(transport: transport) { client in
        let echo = EchoClient(wrapping: client)
        try await connect(echo, config)
        return try await measure(echo, config, counter: counter)
    }
}

/// The transport to `--addr`: TLS trusting `--ca`, with `--server-name` as the authority, which
/// the transport also sends as the TLS server name and verifies the certificate against, as the
/// Go baseline's ServerName does. With gzip, it compresses every request and accepts compressed
/// responses; otherwise it keeps its default, no compression.
func makeTransport(_ config: BenchConfig, counter: WireCounter) throws -> HTTP2ClientTransport.Posix {
    guard let colon = config.addr.lastIndex(of: ":"),
        let port = Int(config.addr[config.addr.index(after: colon)...])
    else {
        throw BenchFailure(description: "--addr must be HOST:PORT, not \(config.addr)")
    }
    var host = String(config.addr[..<colon])
    if host.hasPrefix("[") && host.hasSuffix("]") { host = String(host.dropFirst().dropLast()) }
    let target: any ResolvableTarget =
        if host.contains(":") {
            .ipv6(address: host, port: port)
        } else if host.split(separator: ".").count == 4 && host.allSatisfy({ $0.isNumber || $0 == "." }) {
            .ipv4(address: host, port: port)
        } else {
            .dns(host: host, port: port)
        }
    var transportConfig = HTTP2ClientTransport.Posix.Config.defaults
    transportConfig.http2.authority = config.serverName
    if config.compression == "gzip" {
        transportConfig.compression = .init(algorithm: .gzip, enabledAlgorithms: [.gzip])
    }
    // grpc-swift's default limit on the PING and SETTINGS frames the server sends, 200 in any 10 s,
    // closes the connection to a stock grpc-go server within a fraction of a second under load:
    // grpc-go's BDP estimation sends a PING about once a round trip while data flows. So the
    // client takes the most it allows, 65,535 a second.
    transportConfig.http2.rateLimits.controlFrames = RateLimit(
        maxCount: Int(UInt16.max), window: .seconds(1))
    transportConfig.channelDebuggingCallbacks.onCreateTCPConnection = { channel in
        channel.eventLoop.makeCompletedFuture {
            try channel.pipeline.syncOperations.addHandler(ByteCountingHandler(counter), position: .first)
        }
    }
    let ca = config.ca
    return try HTTP2ClientTransport.Posix(
        target: target,
        transportSecurity: .tls { tls in
            tls.trustRoots = .certificates([.file(path: ca, format: .pem)])
        },
        config: transportConfig
    )
}

/// The bench-pad metadata of --metadata-size, or none. gRPC metadata values must be printable
/// ASCII, so the pad is made of x.
func padMetadata(_ config: BenchConfig) -> Metadata {
    var metadata = Metadata()
    if config.metadataSize > 0 {
        metadata.addString(String(repeating: "x", count: config.metadataSize), forKey: padKey)
    }
    return metadata
}

/// Establishes the connection the workers will share with one call, so that connecting is never
/// part of a measurement. Like the Go baseline, says it could not connect when it fails, which
/// run.py runs a cell again on.
func connect(_ echo: EchoClient, _ config: BenchConfig) async throws {
    var options = CallOptions.defaults
    options.timeout = connectTimeout
    do {
        _ = try await echo.unary(EchoRequest(), metadata: padMetadata(config), options: options)
    } catch {
        throw BenchFailure(description: "could not connect to \(config.addr): \(error)")
    }
}

private enum Outcome: Sendable {
    case worker(Int, WorkerResult)
    case sampled
    case grace
}

/// Runs the workers over the warmup and the measured window and summarizes them.
func measure(_ echo: EchoClient, _ config: BenchConfig, counter: WireCounter) async throws -> JSON {
    let start = Instant.now
    let wallNow = Date().timeIntervalSince1970
    let measureStart = start + duration(seconds: config.warmup)
    let measureEnd = measureStart + duration(seconds: config.duration)
    let wallStart = Int64(
        ((wallNow + Double(micros(measureStart - start)) / 1e6) * 1e6).rounded(.down))
    let sampler = WireSampler(counter: counter, measureStart: measureStart, measureEnd: measureEnd)
    let metadata = padMetadata(config)

    let results = await withTaskGroup(of: Outcome.self) { group in
        for index in 0..<config.concurrency {
            group.addTask {
                let worker = makeWorker(
                    echo, config, metadata: metadata,
                    payload: newPayload(config.payload, size: config.size, worker: index))
                defer { worker.close() }
                let result = await runWorker(
                    worker, sampler: sampler,
                    options: WorkerOptions(config, start: measureStart, end: measureEnd))
                return .worker(index, result)
            }
        }
        // The samples of the window's boundaries, if no worker takes them first.
        group.addTask {
            try? await Task.sleep(until: measureStart, clock: .continuous)
            sampler.observe(.now)
            try? await Task.sleep(until: measureEnd, clock: .continuous)
            sampler.observe(.now)
            return .sampled
        }
        // Operations still running drainGrace after the window are cancelled.
        group.addTask {
            try? await Task.sleep(until: measureEnd + drainGrace, clock: .continuous)
            return .grace
        }
        var results = [WorkerResult?](repeating: nil, count: config.concurrency)
        var remaining = config.concurrency
        while remaining > 0, let outcome = await group.next() {
            switch outcome {
            case .worker(let index, let result):
                results[index] = result
                remaining -= 1
            case .sampled:
                break
            case .grace:
                if !Task.isCancelled { group.cancelAll() }
            }
        }
        // The grace timer, if it is still waiting.
        group.cancelAll()
        return results.compactMap { $0 }
    }
    reportErrors(results)
    return try summarize(config, results, wire: sampler.sample(), wallStart: wallStart)
}

/// The worker of the scenario. `payload` supplies its request messages, a new one for every
/// request.
func makeWorker(
    _ echo: EchoClient, _ config: BenchConfig, metadata: Metadata, payload: any BenchPayload
) -> any BenchWorker {
    switch config.scenario {
    case "unary": UnaryWorker(echo: echo, metadata: metadata, payload: payload)
    case "server-stream":
        ServerStreamWorker(echo: echo, metadata: metadata, payload: payload, messages: config.messages)
    case "client-stream":
        ClientStreamWorker(echo: echo, metadata: metadata, payload: payload, messages: config.messages)
    default: BidiWorker(echo: echo, metadata: metadata, payload: payload)
    }
}

func checkSize(_ got: Int, _ want: Int) throws {
    guard got == want else {
        throw BenchFailure(description: "response message is \(got) bytes, want \(want)")
    }
}

func request(_ message: String, count: Int = 0) -> EchoRequest {
    var request = EchoRequest()
    request.message = message
    request.count = UInt32(count)
    return request
}

// The workers are classes that one task uses at a time, and that the closures of their own calls
// use while that task waits for the call, hence @unchecked Sendable.

/// One unary call of a message from the payload, whose echo must be as long.
final class UnaryWorker: BenchWorker, @unchecked Sendable {
    let echo: EchoClient
    let metadata: Metadata
    var payload: any BenchPayload

    init(echo: EchoClient, metadata: Metadata, payload: any BenchPayload) {
        self.echo = echo
        self.metadata = metadata
        self.payload = payload
    }

    func run(_ moments: Moments) async throws -> Int {
        let req = request(payload.next())
        let response = try await echo.unary(req, metadata: metadata)
        try checkSize(response.message.utf8.count, req.message.utf8.count)
        return 1
    }

    func close() {}
}

/// One server-streaming call asking for `messages` echoes, reading every one.
final class ServerStreamWorker: BenchWorker, @unchecked Sendable {
    let echo: EchoClient
    let metadata: Metadata
    var payload: any BenchPayload
    let messages: Int

    init(echo: EchoClient, metadata: Metadata, payload: any BenchPayload, messages: Int) {
        self.echo = echo
        self.metadata = metadata
        self.payload = payload
        self.messages = messages
    }

    func run(_ moments: Moments) async throws -> Int {
        let req = request(payload.next(), count: messages)
        let size = req.message.utf8.count
        let received = try await echo.serverStream(req, metadata: metadata) { response in
            var received = 0
            for try await message in response.messages {
                try checkSize(message.message.utf8.count, size)
                received += 1
                moments.moved()
            }
            return received
        }
        guard received == messages else {
            throw BenchFailure(description: "received \(received) responses, want \(messages)")
        }
        return received
    }

    func close() {}
}

/// One client-streaming call of `messages` requests, whose response covers them all.
final class ClientStreamWorker: BenchWorker, @unchecked Sendable {
    let echo: EchoClient
    let metadata: Metadata
    var payload: any BenchPayload
    let messages: Int
    /// The bytes of the running call's requests.
    private var sent = 0

    init(echo: EchoClient, metadata: Metadata, payload: any BenchPayload, messages: Int) {
        self.echo = echo
        self.metadata = metadata
        self.payload = payload
        self.messages = messages
    }

    func run(_ moments: Moments) async throws -> Int {
        sent = 0
        let response = try await echo.clientStream(metadata: metadata) { writer in
            for _ in 0..<self.messages {
                let req = request(self.payload.next())
                self.sent += req.message.utf8.count
                try await writer.write(req)
                moments.moved()
            }
        }
        try checkSize(response.message.utf8.count, sent)
        guard response.index == messages else {
            throw BenchFailure(description: "server counted \(response.index) requests, want \(messages)")
        }
        return messages
    }

    func close() {}
}

/// One Bidi stream kept open across operations. grpc-swift 2 scopes a streaming call to the
/// closures that write its requests and read its responses, so the stream runs in a task of its
/// own, which takes the requests from one AsyncStream and hands the responses to another, as an
/// application that keeps a stream open and uses it turn by turn would.
final class BidiStream: @unchecked Sendable {
    private let requests: AsyncStream<EchoRequest>.Continuation
    private var responses: AsyncThrowingStream<EchoResponse, any Error>.AsyncIterator
    private let task: Task<Void, Never>

    init(echo: EchoClient, metadata: Metadata) {
        let (requestStream, requests) = AsyncStream.makeStream(of: EchoRequest.self)
        let (responseStream, responses) = AsyncThrowingStream.makeStream(of: EchoResponse.self)
        self.requests = requests
        self.responses = responseStream.makeAsyncIterator()
        task = Task {
            do {
                try await echo.bidi(metadata: metadata) { writer in
                    for await request in requestStream {
                        try await writer.write(request)
                    }
                } onResponse: { response in
                    for try await message in response.messages {
                        responses.yield(message)
                    }
                }
                responses.finish()
            } catch {
                responses.finish(throwing: error)
            }
        }
    }

    func send(_ request: EchoRequest) throws {
        if case .terminated = requests.yield(request) {
            throw BenchFailure(description: "the stream has ended")
        }
    }

    func receive() async throws -> EchoResponse {
        guard let response = try await responses.next() else {
            throw BenchFailure(description: "the stream ended before its echo")
        }
        return response
    }

    /// Ends the requests, after which the server ends the stream.
    func closeSend() {
        requests.finish()
    }

    func cancel() {
        requests.finish()
        task.cancel()
    }
}

/// Keeps one Bidi stream open for the whole run, opening it again only after an error.
final class BidiWorker: BenchWorker, @unchecked Sendable {
    let echo: EchoClient
    let metadata: Metadata
    var payload: any BenchPayload
    private var stream: BidiStream?
    /// The index the next echo must carry.
    private var next: UInt32 = 0

    init(echo: EchoClient, metadata: Metadata, payload: any BenchPayload) {
        self.echo = echo
        self.metadata = metadata
        self.payload = payload
        open()
    }

    private func open() {
        stream = BidiStream(echo: echo, metadata: metadata)
        next = 0
    }

    private func reset() {
        stream?.cancel()
        stream = nil
    }

    func run(_ moments: Moments) async throws -> Int {
        if stream == nil { open() }
        guard let stream else { return 0 }
        let req = request(payload.next())
        do {
            try stream.send(req)
            let response = try await stream.receive()
            try checkSize(response.message.utf8.count, req.message.utf8.count)
            guard response.index == next else {
                throw BenchFailure(description: "echo index \(response.index), want \(next)")
            }
        } catch {
            reset()
            throw error
        }
        next += 1
        return 1
    }

    func close() {
        stream?.closeSend()
        reset()
    }
}
