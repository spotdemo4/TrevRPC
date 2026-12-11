// TrevRPCGenerator: a build tool plugin that generates the messages and TrevRPC clients of a target's
// `.proto` files as part of its build, with protoc, protoc-gen-swift and protoc-gen-trevrpc-swift
// built from source, so nothing needs installing.
//
// The protos are those of the target. They are compiled relative to their root: the directory of
// the target's trevrpc-swift-config.json, or without one, the target's own directory. The config,
// which an Xcode target needs, holds:
//
//   visibility               "internal", "public" or "package": the generated code's access level
//                            ("internal" by default)
//   messages                 whether protoc-gen-swift generates the messages too (true by default);
//                            false when they come from elsewhere, such as SwiftProtobufPlugin
//   importPaths              further directories that imports are found in
//   protoPathModuleMappings  protoc-gen-swift's module mappings file, for messages from other modules
//   protocPath               the protoc to run instead of swift-protobuf's (or PROTOC_PATH)
//
// Relative paths are relative to the config's directory.
//
// `trevrpc/options.proto`, which sets TrevRPC's method options, is always importable.

import Foundation
import PackagePlugin

@main
struct TrevRPCGenerator {
    static let configName = "trevrpc-swift-config.json"

    /// The generated code's access levels, as both generators name them.
    static let visibilities = ["internal": "Internal", "public": "Public", "package": "Package"]

    struct Config {
        var visibility = "Internal"
        var messages = true
        var importPaths: [URL] = []
        var mappings: URL?
        var protoc: URL?

        /// The config file's fields, as written.
        struct Fields: Decodable {
            var visibility: String?
            var messages: Bool?
            var importPaths: [String]?
            var protoPathModuleMappings: String?
            var protocPath: String?

            static let keys: Set = ["visibility", "messages", "importPaths", "protoPathModuleMappings", "protocPath"]
        }

        /// The config in `file`, whose paths are relative to its directory.
        init(file: URL) throws {
            let dir = file.deletingLastPathComponent()
            let fields: Fields
            do {
                let data = try Data(contentsOf: file)
                // The decoder ignores keys it doesn't know, which would hide a misspelled one.
                guard let object = try JSONSerialization.jsonObject(with: data) as? [String: Any] else {
                    throw PluginError("not a JSON object")
                }
                if let unknown = object.keys.filter({ !Fields.keys.contains($0) }).sorted().first {
                    throw PluginError(
                        "unknown key \(unknown), not one of \(Fields.keys.sorted().joined(separator: ", "))")
                }
                fields = try JSONDecoder().decode(Fields.self, from: data)
            } catch {
                throw PluginError("\(file.fileSystemPath): \(error)")
            }
            if let value = fields.visibility {
                guard let visibility = TrevRPCGenerator.visibilities[value.lowercased()] else {
                    throw PluginError(
                        "\(file.fileSystemPath): visibility must be internal, public or package, not \(value)")
                }
                self.visibility = visibility
            }
            // An absolute path as it is, and a relative one in the config's directory.
            func resolve(_ path: String) -> URL {
                path.hasPrefix("/") ? URL(filePath: path) : dir.appending(path: path)
            }
            messages = fields.messages ?? true
            importPaths = (fields.importPaths ?? []).map(resolve)
            mappings = fields.protoPathModuleMappings.map(resolve)
            protoc = fields.protocPath.map(resolve)
        }

        init() {}
    }

    /// The commands that generate the code of `protos` from the target holding them and `configs`,
    /// or of its `directory`, into `output`.
    func commands(
        protos: [URL],
        configs: [URL],
        directory: URL?,
        output: URL,
        tool: (String) throws -> URL
    ) throws -> [Command] {
        if configs.count > 1 {
            throw PluginError(
                "a target has one \(Self.configName), not \(configs.count): \(configs.map(\.fileSystemPath).sorted().joined(separator: ", "))"
            )
        }
        let config = try configs.first.map { try Config(file: $0) } ?? Config()
        guard let root = configs.first?.deletingLastPathComponent() ?? directory else {
            throw PluginError("an Xcode target's protos need a \(Self.configName) at their root")
        }
        if protos.isEmpty {
            return []
        }

        let rootPath = root.standardizedFileURL.fileSystemPath
        let prefix = rootPath.hasSuffix("/") ? rootPath : rootPath + "/"
        var relative: [String] = []
        for proto in protos {
            let path = proto.standardizedFileURL.fileSystemPath
            guard path.hasPrefix(prefix) else {
                throw PluginError("\(path) is outside \(rootPath), the root of the target's protos")
            }
            relative.append(String(path.dropFirst(prefix.count)))
        }
        relative.sort()

        let protoc: URL
        if let path = config.protoc {
            protoc = path
        } else if let path = ProcessInfo.processInfo.environment["PROTOC_PATH"], !path.isEmpty {
            protoc = URL(filePath: path)
        } else {
            protoc = try tool("protoc")
        }
        let swift = try tool("protoc-gen-swift")
        let trevrpc = try tool("protoc-gen-trevrpc-swift")

        // TrevRPC's own protos, beside this plugin in the package's checkout.
        let include = URL(filePath: #filePath)
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .appending(path: "proto")
        let options = include.appending(path: "trevrpc/options.proto")
        guard FileManager.default.fileExists(atPath: options.fileSystemPath) else {
            throw PluginError("\(options.fileSystemPath), which the plugin's package holds, is missing")
        }

        // Both generators name each file as the path of its proto with `_` for `/`, so the files
        // the build expects are known before they run, and protos of the same name in different
        // directories don't make files of the same name.
        var shared = ["Visibility=\(config.visibility)", "FileNaming=PathToUnderscores"]
        if let mappings = config.mappings {
            shared.append("ProtoPathModuleMappings=\(mappings.fileSystemPath)")
        }
        let out = output.fileSystemPath
        var arguments = [
            "--plugin=protoc-gen-trevrpc-swift=\(trevrpc.fileSystemPath)",
            "--trevrpc-swift_out=\(out)",
            "--trevrpc-swift_opt=\((shared + ["EmptyFiles=true"]).joined(separator: ","))",
        ]
        if config.messages {
            // protoc-gen-trevrpc-swift imports with the access level of what it declares, as a
            // module with InternalImportsByDefault needs, beyond internal.
            let messages = config.visibility == "Internal" ? shared : shared + ["UseAccessLevelOnImports=true"]
            arguments += [
                "--plugin=protoc-gen-swift=\(swift.fileSystemPath)",
                "--swift_out=\(out)",
                "--swift_opt=\(messages.joined(separator: ","))",
            ]
        }
        arguments.append("--proto_path=\(rootPath)")
        arguments += config.importPaths.map { "--proto_path=\($0.fileSystemPath)" }
        arguments.append("--proto_path=\(include.fileSystemPath)")
        arguments += relative.map { prefix + $0 }

        var outputs: [URL] = []
        for path in relative {
            let name = path.dropLast(".proto".count).replacing("/", with: "_")
            outputs.append(output.appending(path: name + ".trevrpc.swift"))
            if config.messages {
                outputs.append(output.appending(path: name + ".pb.swift"))
            }
        }
        // Whatever the protos may import, so that a change to it generates them again.
        var inputs = protos + configs + [trevrpc, options]
        if config.messages {
            inputs.append(swift)
        }
        if let mappings = config.mappings {
            inputs.append(mappings)
        }
        for dir in config.importPaths {
            inputs += Self.protos(in: dir)
        }
        return [
            .buildCommand(
                displayName: "Generating Swift code for \(relative.count) proto files in \(rootPath)",
                executable: protoc,
                arguments: arguments,
                inputFiles: inputs,
                outputFiles: outputs
            )
        ]
    }

    /// The `.proto` files in `dir` and its subdirectories.
    static func protos(in dir: URL) -> [URL] {
        guard let files = FileManager.default.enumerator(at: dir, includingPropertiesForKeys: nil) else {
            return []
        }
        return files.compactMap { $0 as? URL }.filter { $0.pathExtension == "proto" }
    }
}

struct PluginError: Error, CustomStringConvertible {
    var description: String

    init(_ description: String) {
        self.description = description
    }
}

extension TrevRPCGenerator: BuildToolPlugin {
    func createBuildCommands(context: PluginContext, target: any Target) async throws -> [Command] {
        guard let target = target as? SwiftSourceModuleTarget else {
            throw PluginError("\(target.name) is not a Swift target, which TrevRPCGenerator generates Swift for")
        }
        return try commands(
            protos: target.sourceFiles(withSuffix: ".proto").map(\.url),
            configs: target.sourceFiles.filter { $0.url.lastPathComponent == Self.configName }.map(\.url),
            directory: target.directoryURL,
            output: context.pluginWorkDirectoryURL,
            tool: { try context.tool(named: $0).url }
        )
    }
}

#if canImport(XcodeProjectPlugin)
    import XcodeProjectPlugin

    extension TrevRPCGenerator: XcodeBuildToolPlugin {
        func createBuildCommands(context: XcodePluginContext, target: XcodeTarget) throws -> [Command] {
            try commands(
                protos: target.inputFiles.filter { $0.url.pathExtension == "proto" }.map(\.url),
                configs: target.inputFiles.filter { $0.url.lastPathComponent == Self.configName }.map(\.url),
                directory: nil,
                output: context.pluginWorkDirectoryURL,
                tool: { try context.tool(named: $0).url }
            )
        }
    }
#endif

extension URL {
    /// The path, unescaped, as protoc takes it.
    fileprivate var fileSystemPath: String {
        path(percentEncoded: false)
    }
}
