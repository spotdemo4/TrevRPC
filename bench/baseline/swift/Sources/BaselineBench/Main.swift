// Command trevrpc-bench-baseline-swift is the grpc-swift baseline for TrevRPC's load benchmarks
// (see README.md): its bench subcommand is a load client with the same flags and JSON line as the
// Go baseline's, over gRPC only. It has no server; it runs against the Go baseline's.
//
// It prints one JSON line and exits 0, or prints why it failed to stderr and exits 1: `could not
// connect` when it did not connect, and `no operation completed inside the measured window` when
// no operation completed and no message moved there and none failed. A command line that does not
// make a cell exits 2.

import Foundation

@main
enum Main {
    static let usage = "usage: trevrpc-bench-baseline-swift bench [flags]"

    static func main() async {
        exit(await run(Array(CommandLine.arguments.dropFirst())))
    }

    static func run(_ arguments: [String]) async -> Int32 {
        guard let subcommand = arguments.first else {
            complain(usage)
            return 2
        }
        guard subcommand == "bench" else {
            complain("trevrpc-bench-baseline-swift: unknown subcommand \"\(subcommand)\"\n\(usage)")
            return 2
        }
        let rest = arguments.dropFirst()
        if rest.first == "--help" || rest.first == "-h" {
            print(BenchConfig.usage)
            return 0
        }
        let config: BenchConfig
        do {
            config = try BenchConfig.parse(rest)
        } catch {
            complain("trevrpc-bench-baseline-swift: \(error)\n\(BenchConfig.usage)")
            return 2
        }
        do {
            let result = try await runBench(config)
            FileHandle.standardOutput.write(Data((result.rendered + "\n").utf8))
            return 0
        } catch {
            complain("trevrpc-bench-baseline-swift: \(error)")
            return 1
        }
    }
}
