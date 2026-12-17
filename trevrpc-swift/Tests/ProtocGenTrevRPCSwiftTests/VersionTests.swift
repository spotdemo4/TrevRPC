// `--version`, which the trevrpc CLI runs to check an installed plugin against the version a project
// pins. The trevrpc-swift package checks that the version is its own.

import Foundation
import Testing

@testable import protoc_gen_trevrpc_swift

/// A class in the test bundle, to find the bundle by.
private final class BundleMarker {}

@Suite struct VersionTests {
    @Test func theLineIsTheNameAndVersion() throws {
        let line = TrevRPCGenerator.versionLine
        #expect(line == "protoc-gen-trevrpc-swift \(trevRPCVersion)")
        #expect(line.wholeMatch(of: /protoc-gen-trevrpc-\S+ \S+/) != nil)
        // A release, as bumper writes it: no leading v.
        #expect(trevRPCVersion.wholeMatch(of: /\d+\.\d+\.\d+/) != nil)
    }

    @Test func theExecutablePrintsItWithoutReadingStandardInput() async throws {
        // The test bundle sits in the products directory, next to the plugin it depends on. On
        // Apple's platforms the main bundle is the SwiftPM helper that loads the test bundle, which
        // the bundle of a class defined here is.
        #if canImport(Darwin)
            var products = Bundle(for: BundleMarker.self).bundleURL
        #else
            var products = Bundle.main.bundleURL
        #endif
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
        // A worker blocks until it exits and resumes the wait; a timeout that terminates it is only
        // a backstop. On Linux, a terminationHandler, or a cancelled Task.sleep, crashes the test
        // runner, so both are Dispatch's.
        try process.run()
        let timeout = DispatchWorkItem { process.terminate() }
        DispatchQueue.global().asyncAfter(deadline: .now() + .seconds(60), execute: timeout)
        await withCheckedContinuation { continuation in
            DispatchQueue.global().async {
                process.waitUntilExit()
                continuation.resume()
            }
        }
        timeout.cancel()
        let status = process.terminationReason
        try input.fileHandleForWriting.close()

        #expect(status == .exit, "--version did not exit")
        #expect(process.terminationStatus == 0)
        let printed = String(decoding: output.fileHandleForReading.readDataToEndOfFile(), as: UTF8.self)
        #expect(printed == TrevRPCGenerator.versionLine + "\n")
    }
}
