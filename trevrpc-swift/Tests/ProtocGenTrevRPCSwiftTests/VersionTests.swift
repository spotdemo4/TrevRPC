// `--version`, which the trevrpc CLI runs to check an installed plugin against the version a project
// pins. The trevrpc-swift package checks that the version is its own.

import Foundation
import Testing

@testable import protoc_gen_trevrpc_swift

@Suite struct VersionTests {
    @Test func theLineIsTheNameAndVersion() throws {
        let line = TrevRPCGenerator.versionLine
        #expect(line == "protoc-gen-trevrpc-swift \(trevRPCVersion)")
        #expect(line.wholeMatch(of: /protoc-gen-trevrpc-\S+ \S+/) != nil)
        // A release, as bumper writes it: no leading v.
        #expect(trevRPCVersion.wholeMatch(of: /\d+\.\d+\.\d+/) != nil)
    }

    @Test func theExecutablePrintsItWithoutReadingStandardInput() async throws {
        // The test bundle sits in the products directory, next to the plugin it depends on.
        var products = Bundle.main.bundleURL
        if products.pathExtension == "xctest" { products.deleteLastPathComponent() }
        let executable = products.appendingPathComponent("protoc-gen-trevrpc-swift")
        try #require(FileManager.default.isExecutableFile(atPath: executable.path))

        let process = Process()
        process.executableURL = executable
        process.arguments = ["--version"]
        // Stdin stays open and empty until the plugin exits: reading it would block until the wait
        // gives up.
        let input = Pipe()
        let output = Pipe()
        process.standardInput = input
        process.standardOutput = output
        try process.run()
        let deadline = ContinuousClock.now + .seconds(60)
        while process.isRunning, ContinuousClock.now < deadline {
            try await Task.sleep(for: .milliseconds(10))
        }
        if process.isRunning { process.terminate() }
        try input.fileHandleForWriting.close()
        process.waitUntilExit()

        #expect(process.terminationStatus == 0)
        let printed = String(decoding: output.fileHandleForReading.readDataToEndOfFile(), as: UTF8.self)
        #expect(printed == TrevRPCGenerator.versionLine + "\n")
    }
}
