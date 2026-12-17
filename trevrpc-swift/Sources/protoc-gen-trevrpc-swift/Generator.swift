// protoc-gen-trevrpc-swift: generates TrevRPC clients for the messages protoc-gen-swift generates.
//
// For each `.proto` file with services it writes `<file>.trevrpc.swift`, next to protoc-gen-swift's
// `<file>.pb.swift`, and named as that is. Each service gets an enum of `MethodDescriptor`s, one per method, carrying its
// `(trevrpc.method)` options, and a client struct whose methods call them on a `TrevRPC.Channel`.
// A file that imports `buf/validate/validate.proto`, directly or through other files, also embeds
// the descriptors of itself and every file it imports, which its method descriptors carry for
// request validators: SwiftProtobuf keeps no descriptors at run time.
//
// Parameters, comma separated as protoc-gen-swift's:
//   Visibility=Internal|Public|Package  the access level of what it declares (Internal by default)
//   ProtoPathModuleMappings=<file>      protoc-gen-swift's module mappings, for message types and
//                                       imports from other modules
//   FileNaming=FullPath|PathToUnderscores|DropPath
//                                       protoc-gen-swift's naming of the files: `dir/file`, `dir_file`
//                                       or `file` (FullPath by default)
//   EmptyFiles=true|false               whether a file without services gets a file too, with no
//                                       code, as a build system that names its outputs before it
//                                       runs needs, such as the TrevRPCGenerator build plugin (false
//                                       by default)
//
// The trevrpc-cli-test check runs this plugin through the trevrpc code generator on the protos of
// cli/tests/swift, against cli/tests/swift/expected: a change to its output needs those files too.

import SwiftProtobuf
import SwiftProtobufPluginLibrary

struct GeneratorError: Error, CustomStringConvertible {
    var description: String
}

/// Describes `error` as protoc reports it, without the source location in swift-protobuf that a
/// `SwiftProtobufError` names, which moves with every change to swift-protobuf: its description
/// is `<code> (at SourceLocation(…)): <message>`, and the message itself isn't public.
func describe(_ error: any Error) -> String {
    let text = String(describing: error)
    guard let error = error as? SwiftProtobufError else { return text }
    let code = String(describing: error.code)
    let prefix = "\(code) (at SourceLocation("
    let location = text.dropFirst(prefix.count)
    guard text.hasPrefix(prefix), let end = location.firstRange(of: ")): ") else { return text }
    return "\(code): \(location[end.upperBound...])"
}

@main
struct TrevRPCGenerator: CodeGenerator {
    /// The line `--version` prints, which the trevrpc CLI reads to check the plugin against the
    /// version a project pins.
    static let versionLine = "protoc-gen-trevrpc-swift \(trevRPCVersion)"

    /// Runs the plugin. `--version` is answered here, with the name protoc runs the plugin by
    /// rather than the name of the executable, which SwiftProtobufPluginLibrary prints.
    static func main() {
        if CommandLine.arguments.dropFirst().first == "--version" {
            print(versionLine)
            return
        }
        Self().main(nil)
    }

    var version: String? { trevRPCVersion }
    var projectURL: String? { "https://trev.zip/llc/TrevRPC" }
    var supportedFeatures: [Google_Protobuf_Compiler_CodeGeneratorResponse.Feature] {
        [.proto3Optional, .supportsEditions]
    }
    var supportedEditionRange: ClosedRange<Google_Protobuf_Edition> { .proto2 ... .edition2024 }
    var customOptionExtensions: [any AnyMessageExtension] { [Trevrpc_Extensions_method] }

    func generate(
        files: [FileDescriptor],
        parameter: any CodeGeneratorParameter,
        protoCompilerContext: any ProtoCompilerContext,
        generatorOutputs: any GeneratorOutputs
    ) throws {
        var visibility = "internal"
        var mappings = ProtoFileToModuleMappings()
        var naming = FileNaming.fullPath
        var emptyFiles = false
        for (key, value) in parameter.parsedPairs {
            switch key {
            case "Visibility":
                switch value.lowercased() {
                case "internal": visibility = "internal"
                case "public": visibility = "public"
                case "package": visibility = "package"
                default: throw GeneratorError(description: "unknown Visibility \(value)")
                }
            case "ProtoPathModuleMappings":
                do {
                    mappings = try ProtoFileToModuleMappings(path: value)
                } catch {
                    throw GeneratorError(description: describe(error))
                }
            case "FileNaming":
                guard let value = FileNaming(value) else {
                    throw GeneratorError(description: "unknown FileNaming \(value)")
                }
                naming = value
            case "EmptyFiles":
                switch value.lowercased() {
                case "true": emptyFiles = true
                case "false": emptyFiles = false
                default: throw GeneratorError(description: "unknown EmptyFiles \(value)")
                }
            default:
                throw GeneratorError(description: "unknown parameter \(key)")
            }
        }
        for file in files where emptyFiles || !file.services.isEmpty {
            for service in file.services {
                try validateOptions(service)
            }
            let generator = FileGenerator(file: file, visibility: visibility, mappings: mappings)
            try generatorOutputs.add(
                fileName: naming.name(of: file.name), contents: try generator.generate(parameter: parameter.parameter))
        }
    }

    /// Rejects a delivery other than reliable on a direction its method does not stream.
    private func validateOptions(_ service: ServiceDescriptor) throws {
        for method in service.methods where method.options.hasTrevrpc_method {
            let settings = method.options.Trevrpc_method
            let name = "\(service.fullName).\(method.name)"
            if delivery(settings.requestDelivery) != nil && !method.clientStreaming {
                throw GeneratorError(
                    description: "\(name): request_delivery requires a client-streaming or bidirectional method")
            }
            if delivery(settings.responseDelivery) != nil && !method.serverStreaming {
                throw GeneratorError(
                    description: "\(name): response_delivery requires a server-streaming or bidirectional method")
            }
        }
    }
}

/// How the generated files are named, as protoc-gen-swift names its own with the same parameter.
enum FileNaming {
    case fullPath
    case pathToUnderscores
    case dropPath

    init?(_ value: String) {
        switch value.lowercased() {
        case "fullpath", "full_path": self = .fullPath
        case "pathtounderscores", "path_to_underscores": self = .pathToUnderscores
        case "droppath", "drop_path": self = .dropPath
        default: return nil
        }
    }

    /// The name of the file generated for the `.proto` file named `proto`.
    func name(of proto: String) -> String {
        let path = NamingUtils.stripProto(filename: proto)
        let base = path.split(separator: "/", omittingEmptySubsequences: false).last.map(String.init) ?? path
        let dir = path.dropLast(base.count)
        let name =
            switch self {
            case .fullPath: path
            case .pathToUnderscores: String(dir.replacing("/", with: "_")) + base
            case .dropPath: base
            }
        return name + ".trevrpc.swift"
    }
}

/// The `Delivery` case of a delivery option; `nil` for reliable, the default, and for values this
/// plugin does not know.
func delivery(_ value: Trevrpc_Delivery) -> String? {
    switch value {
    case .droppable: "droppable"
    case .unreliable: "unreliable"
    default: nil
    }
}

/// The `MethodCompression` case of a compression option; `nil` for unspecified and unknown values.
func compression(_ value: Trevrpc_Compression) -> String? {
    switch value {
    case .message: "message"
    case .stream: "stream"
    default: nil
    }
}

struct FileGenerator {
    let file: FileDescriptor
    let visibility: String
    let mappings: ProtoFileToModuleMappings
    let namer: SwiftProtobufNamer

    init(file: FileDescriptor, visibility: String, mappings: ProtoFileToModuleMappings) {
        self.file = file
        self.visibility = visibility
        self.mappings = mappings
        namer = SwiftProtobufNamer(currentFile: file, protoFileToModuleMappings: mappings)
    }

    func generate(parameter: String) throws -> String {
        var p = CodePrinter(indent: "    ".unicodeScalars, addNewlines: true)
        p.print(
            """
            // DO NOT EDIT.
            // swift-format-ignore-file
            //
            // Generated by protoc-gen-trevrpc-swift with parameter "\(parameter)".
            // Source: \(file.name)

            """)
        // A file without services, which EmptyFiles asks for, imports nothing: its module may not
        // depend on TrevRPC.
        if file.services.isEmpty {
            return p.content
        }
        let access = visibility == "internal" ? "" : "\(visibility) "
        var imports = ["SwiftProtobuf", "TrevRPC"]
        imports.append(contentsOf: mappings.neededModules(forFile: file) ?? [])
        for module in imports {
            p.print("\(access)import \(module)")
        }
        let descriptorSet = validatedDescriptorSet(file)
        if let descriptorSet {
            p.print("")
            p.print("/// The descriptors of \(file.name) and of every file it imports, which its method descriptors")
            p.print(
                "/// carry for request validators, such as TrevRPCProtoValidate's, to read buf.validate rules from.")
            p.print(
                "fileprivate let \(descriptorSetName) = TrevRPC.DescriptorSet(base64: \"\(base64(descriptorSet))\")")
        }
        for service in file.services {
            p.print("")
            try generateDescriptors(&p, service, validated: descriptorSet != nil)
            p.print("")
            generateClient(&p, service)
        }
        return p.content
    }

    private func serviceName(_ service: ServiceDescriptor) -> String {
        namer.typePrefix(forFile: service.file) + service.name
    }

    private func methodName(_ method: MethodDescriptor) -> String {
        escape(NamingUtils.toLowerCamelCase(method.name))
    }

    private func kind(_ method: MethodDescriptor) -> String {
        switch (method.clientStreaming, method.serverStreaming) {
        case (false, false): "unary"
        case (true, false): "clientStreaming"
        case (false, true): "serverStreaming"
        case (true, true): "bidiStreaming"
        }
    }

    private func generateDescriptors(_ p: inout CodePrinter, _ service: ServiceDescriptor, validated: Bool) throws {
        p.print("/// The methods of \(service.fullName).")
        p.print("\(visibility) enum \(serviceName(service)) {")
        p.withIndentation { p in
            for method in service.methods {
                let request = namer.fullName(message: method.inputType)
                let response = namer.fullName(message: method.outputType)
                var arguments = [
                    "path: \"/\(service.fullName)/\(method.name)\"",
                    "kind: .\(kind(method))",
                ]
                if method.options.hasTrevrpc_method {
                    let settings = method.options.Trevrpc_method
                    if let delivery = delivery(settings.requestDelivery) {
                        arguments.append("requestDelivery: .\(delivery)")
                    }
                    if let delivery = delivery(settings.responseDelivery) {
                        arguments.append("responseDelivery: .\(delivery)")
                    }
                    if let compression = compression(settings.compression) {
                        arguments.append("compression: .\(compression)")
                    }
                    if settings.hasPriority {
                        let urgency = settings.priority.hasUrgency ? settings.priority.urgency : 3
                        arguments.append(
                            "priority: TrevRPC.Priority(urgency: \(urgency), incremental: \(settings.priority.incremental))"
                        )
                    }
                }
                // SwiftProtobuf keeps no field options at run time, so the runtime learns here which
                // message types hold a field marked debug_redact.
                if hasRedactedField(method.inputType) {
                    arguments.append("requestRedacted: true")
                }
                if hasRedactedField(method.outputType) {
                    arguments.append("responseRedacted: true")
                }
                if validated {
                    arguments.append("descriptorSet: \(descriptorSetName)")
                }
                p.print("/// The \(service.fullName).\(method.name) method.")
                p.print(
                    "\(visibility) static let \(methodName(method)) = TrevRPC.MethodDescriptor<\(request), \(response)>("
                )
                p.withIndentation { p in
                    for (index, argument) in arguments.enumerated() {
                        p.print(argument + (index == arguments.count - 1 ? "" : ","))
                    }
                }
                p.print(")")
            }
        }
        p.print("}")
        for method in service.methods where method.options.hasTrevrpc_method {
            let settings = method.options.Trevrpc_method
            if settings.hasPriority && settings.priority.hasUrgency && settings.priority.urgency > 7 {
                throw GeneratorError(
                    description:
                        "\(service.fullName).\(method.name): priority urgency \(settings.priority.urgency) is above 7")
            }
            // The Swift client sends no early data; the option is only checked.
            if settings.earlyData && method.clientStreaming {
                throw GeneratorError(
                    description:
                        "\(service.fullName).\(method.name): early_data requires a unary or server-streaming method")
            }
        }
    }

    private func generateClient(_ p: inout CodePrinter, _ service: ServiceDescriptor) {
        let comments = service.protoSourceComments()
        if comments.isEmpty {
            p.print("/// A client of \(service.fullName).")
        } else {
            p.print(comments, newlines: false)
        }
        let descriptors = serviceName(service)
        p.print("\(visibility) struct \(descriptors)Client: Sendable {")
        p.withIndentation { p in
            p.print("\(visibility) let channel: TrevRPC.Channel")
            p.print("")
            p.print("\(visibility) init(_ channel: TrevRPC.Channel) {")
            p.printIndented("self.channel = channel")
            p.print("}")
            for method in service.methods {
                let request = namer.fullName(message: method.inputType)
                let response = namer.fullName(message: method.outputType)
                let name = methodName(method)
                let descriptor = "\(descriptors).\(name)"
                let options = "options: TrevRPC.CallOptions = TrevRPC.CallOptions()"
                p.print("")
                let comments = method.protoSourceComments()
                if !comments.isEmpty {
                    p.print(comments, newlines: false)
                }
                switch (method.clientStreaming, method.serverStreaming) {
                case (false, false):
                    p.print(
                        "\(visibility) func \(name)(_ request: \(request), \(options)) async throws(TrevRPC.RPCError) -> \(response) {"
                    )
                    p.printIndented("try await channel.unary(\(descriptor), request, options: options)")
                case (false, true):
                    p.print(
                        "\(visibility) func \(name)(_ request: \(request), \(options)) -> TrevRPC.ServerStreamingCall<\(response)> {"
                    )
                    p.printIndented("channel.serverStream(\(descriptor), request, options: options)")
                case (true, false):
                    p.print(
                        "\(visibility) func \(name)(\(options)) -> TrevRPC.ClientStreamingCall<\(request), \(response)> {"
                    )
                    p.printIndented("channel.clientStream(\(descriptor), options: options)")
                case (true, true):
                    p.print(
                        "\(visibility) func \(name)(\(options)) -> TrevRPC.BidiStreamingCall<\(request), \(response)> {"
                    )
                    p.printIndented("channel.bidiStream(\(descriptor), options: options)")
                }
                p.print("}")
            }
        }
        p.print("}")
    }
}

/// The file-private constant of a generated file's descriptor set.
let descriptorSetName = "trevrpcDescriptorSet"

/// The encoded `FileDescriptorSet` of `file` and every file it imports, directly or not, each before
/// the files that import it, as protoc lists them, without source code info; `nil` when none of
/// them is `buf/validate/validate.proto`, so that no file without `buf.validate` rules carries
/// descriptors. The options keep the extensions the plugin does not know, such as the rules, as
/// the unknown fields protoc sent them as.
func validatedDescriptorSet(_ file: FileDescriptor) -> [UInt8]? {
    var seen = Set<String>()
    var files: [FileDescriptor] = []
    func visit(_ file: FileDescriptor) {
        guard seen.insert(file.name).inserted else { return }
        for dependency in file.dependencies {
            visit(dependency)
        }
        files.append(file)
    }
    visit(file)
    guard seen.contains("buf/validate/validate.proto") else { return nil }
    var set = Google_Protobuf_FileDescriptorSet()
    set.file = files.map { $0.extractProto() }
    // Encoding a descriptor protoc sent cannot fail: every string came from UTF-8.
    return try! set.serializedBytes()
}

/// `bytes` as standard base64 text with padding (RFC 4648 §4), which `TrevRPC.DescriptorSet(base64:)`
/// decodes.
func base64(_ bytes: [UInt8]) -> String {
    let alphabet = Array("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/".utf8)
    var out: [UInt8] = []
    out.reserveCapacity((bytes.count + 2) / 3 * 4)
    var index = 0
    while index < bytes.count {
        let count = min(3, bytes.count - index)
        var triple = UInt32(bytes[index]) << 16
        if count > 1 { triple |= UInt32(bytes[index + 1]) << 8 }
        if count > 2 { triple |= UInt32(bytes[index + 2]) }
        for offset in 0..<4 {
            out.append(offset <= count ? alphabet[Int(triple >> (18 - 6 * offset) & 0x3F)] : UInt8(ascii: "="))
        }
        index += 3
    }
    return String(decoding: out, as: UTF8.self)
}

/// Whether messages of `message` contain a field marked `debug_redact`, directly or in a message
/// field, map value or repeated message, however deeply nested.
func hasRedactedField(_ message: Descriptor) -> Bool {
    var visiting = Set<String>()
    func walk(_ message: Descriptor) -> Bool {
        guard visiting.insert(message.fullName).inserted else { return false }
        for field in message.fields {
            if field.options.debugRedact { return true }
            if let nested = field.messageType, walk(nested) { return true }
        }
        return false
    }
    return walk(message)
}

/// `name` with an underscore when it names a member a client already has, and in backquotes when it
/// is a Swift keyword.
func escape(_ name: String) -> String {
    if name == "channel" || name == "init" {
        return name + "_"
    }
    let keywords =
        swiftKeywordsUsedInDeclarations
        .union(swiftKeywordsUsedInStatements)
        .union(swiftKeywordsUsedInExpressionsAndTypes)
        .union(["self", "Type", "Protocol"])
    return keywords.contains(name) ? "`\(name)`" : name
}
