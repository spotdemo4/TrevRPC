// The Swift load-benchmark client: the `bench` subcommand of bench/README.md.
//
//     trevrpc-interop-swift bench --addr <host:port> [--tcp-addr <host:port>] --ca <cert.pem>
//                                 [--server-name localhost] --transport quic|tcp --scenario <name> ...
//
// Every worker is a task on Swift's global concurrent executor, and the channels' connections run
// on swift-nio's event loops, as in an app. It prints one JSON line and exits 0, or prints why it
// failed as the last line of stderr and exits 1: `could not connect: ...` when a channel did not
// connect, and `no operation completed in the ...` when no operation finished inside the window and
// no message moved there. Settings that do not make a cell exit 2. The connection stats count no
// bytes received, so the result has no `wire_bytes_per_msg`.

import Foundation
import TrevRPC
import TrevRPCNIOQUIC
import TrevRPCProtoValidate
import TrevRPCQMux

/// How long operations still running when the window ends get to finish before they are cancelled.
let benchGrace = 10.0

enum Bench {
    /// Runs the cell of `arguments`, the command line after `bench`, and returns the exit status.
    static func main(_ arguments: [String]) async -> Int32 {
        if arguments.first == "--help" || arguments.first == "-h" {
            say(BenchConfig.usage)
            return 0
        }
        let config: BenchConfig
        do {
            config = try BenchConfig.parse(arguments)
        } catch {
            complain("bench: \(error)\n\(BenchConfig.usage)")
            return 2
        }
        var options = ChannelOptions()
        if let path = config.dictionary {
            do {
                let data = try Data(contentsOf: URL(fileURLWithPath: path))
                options.compression = try Compression(dictionaries: [
                    CompressionDictionary(Array(data), messages: interopMessageTypes)
                ])
            } catch {
                complain("bench: invalid --dictionary: \(error)")
                return 2
            }
        }
        config.applyConnections(to: &options)
        if config.clientValidation == "on" {
            options.validator = ProtoValidateValidator()
        }
        if config.metadataScope == "connection" && config.metadataSize > 0 {
            options.connectionMetadata = Metadata(strings: [
                padKey: String(repeating: "x", count: config.metadataSize)
            ])
        }
        let channels: [Channel]
        do {
            // Every channel has a dialer, and so connections, of its own, as that many clients would.
            channels = try (0..<config.connections).map { _ in
                try Channel(address: config.addr, dialer: dialer(config), options: options)
            }
        } catch {
            complain("bench: \(error)")
            return 2
        }
        defer {
            for channel in channels { channel.close() }
        }
        do {
            for channel in channels {
                try await channel.connect()
            }
        } catch {
            complain("bench: could not connect: \(error)")
            return 1
        }
        let transport = channels[0].transport?.rawValue ?? (config.transport == "tcp" ? "qmux" : "quic")
        do {
            let result = try await run(config, transport: transport, clients: channels.map(BenchClients.init))
            say(JSON.object(result).rendered)
            return 0
        } catch {
            complain("bench: \(error)")
            return 1
        }
    }

    static func dialer(_ config: BenchConfig) -> any Dialer {
        config.transport == "tcp"
            ? QMuxDialer(
                address: config.tcpAddr ?? config.addr, serverName: config.serverName, trustRootsPath: config.ca)
            : QUICDialer(serverName: config.serverName, trustRootsPath: config.ca)
    }

    /// Runs the cell's workers over `clients` and returns its result line.
    static func run(
        _ config: BenchConfig, transport: String, clients: [BenchClients], clock: BenchClock = .system,
        wall: @Sendable () -> Double = { Date().timeIntervalSince1970 }
    ) async throws(BenchError) -> [(String, JSON)] {
        // The wall clock at the window's start, for the timeline: the runner times outages by it.
        let wallOffset = wall() - clock.now()
        let start = clock.now() + config.warmup
        let end = start + config.duration
        let timeline =
            config.timelineMillis > 0
            ? Timeline(start: start, duration: config.duration, bucketMillis: config.timelineMillis) : nil
        let bulkCount = BulkCount()
        var bulk: [Task<Void, Never>] = []
        if config.bulk {
            var options = callOptions(config)
            // paced-bulk leaves the bulk call at the default priority, which the paced calls have too.
            if config.scenario == "paced-background" {
                options.priority = Priority(urgency: 7, incremental: true)
            }
            bulk = clients.map { clients in
                Task { [options] in
                    await runBulk(
                        { clients.echo.serverStream(bulkRequest, options: options) }, count: bulkCount, clock: clock)
                }
            }
        }
        let workers = await runWorkers(
            config.concurrency, timeline: timeline, start: start, end: end, clock: clock
        ) { index in
            workload(
                config, clients[index % clients.count],
                payload: newPayload(config.payload, size: config.size, worker: index), clock: clock)
        }
        for task in bulk { task.cancel() }
        for task in bulk { await task.value }

        var result = try summarize(config, transport: transport, workers)
        if var timeline {
            for worker in workers {
                if let counts = worker.timeline { timeline.merge(counts) }
            }
            result.append(
                (
                    "timeline",
                    .object([
                        ("start_unix_us", .int(Int(((start + wallOffset) * 1e6).rounded()))),
                        ("bucket_ms", .int(config.timelineMillis)),
                        ("msgs", .array(timeline.msgs.map { .int($0) })),
                    ])
                ))
        }
        if config.bulk {
            result.append(("bulk_msgs", .int(bulkCount.responses)))
        }
        return result
    }

    private enum Outcome: Sendable {
        case worker(Int, WorkerResult)
        case grace
    }

    /// Runs `concurrency` workers, worker `i` the workload `workload(i)` in a task of its own, until
    /// the end of the window, and cancels those still running `benchGrace` after it; returns what
    /// each measured, in order.
    static func runWorkers(
        _ concurrency: Int, timeline: Timeline?, start: Double, end: Double, clock: BenchClock,
        workload: @escaping @Sendable (Int) -> any BenchWorkload
    ) async -> [WorkerResult] {
        await withTaskGroup(of: Outcome.self) { group in
            for index in 0..<concurrency {
                group.addTask {
                    var result = WorkerResult(timeline: timeline)
                    await workload(index).work(into: &result, start: start, end: end)
                    return .worker(index, result)
                }
            }
            group.addTask {
                await clock.sleep(max(end + benchGrace - clock.now(), 0))
                return .grace
            }
            var results = [WorkerResult?](repeating: nil, count: concurrency)
            var remaining = concurrency
            while remaining > 0, let outcome = await group.next() {
                switch outcome {
                case .worker(let index, let result):
                    results[index] = result
                    remaining -= 1
                case .grace:
                    group.cancelAll()
                }
            }
            // The grace timer, if it is still waiting.
            group.cancelAll()
            return results.compactMap { $0 }
        }
    }

    static func complain(_ line: String) {
        FileHandle.standardError.write(Data((line + "\n").utf8))
    }
}
