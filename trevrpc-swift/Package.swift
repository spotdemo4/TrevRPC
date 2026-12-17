// swift-tools-version: 6.4
// The Swift TrevRPC client. TrevRPC holds the protocol and has no transport of its own;
// TrevRPCNIOQUIC connects it over native QUIC with swift-nio-quic, on Linux and on Apple platforms.
// protoc-gen-trevrpc-swift generates clients for the messages protoc-gen-swift generates, and the
// TrevRPCGenerator build plugin runs both on a target's protos as part of its build.

import PackageDescription

let swiftSettings: [SwiftSetting] = [
    .enableUpcomingFeature("ExistentialAny"),
    .enableUpcomingFeature("InternalImportsByDefault"),
    .enableUpcomingFeature("MemberImportVisibility"),
]

let package = Package(
    name: "trevrpc-swift",
    // swift-nio-quic's APIs are available from the 27 releases of Apple's platforms.
    platforms: [.macOS("27.0"), .iOS("27.0"), .tvOS("27.0"), .visionOS("27.0"), .watchOS("27.0")],
    products: [
        .library(name: "TrevRPC", targets: ["TrevRPC"]),
        .library(name: "TrevRPCNIOQUIC", targets: ["TrevRPCNIOQUIC"]),
        .library(name: "TrevRPCQMux", targets: ["TrevRPCQMux"]),
        .library(name: "TrevRPCProtoValidate", targets: ["TrevRPCProtoValidate"]),
        .executable(name: "protoc-gen-trevrpc-swift", targets: ["protoc-gen-trevrpc-swift"]),
        .executable(name: "trevrpc-interop-swift", targets: ["TrevRPCInterop"]),
        .plugin(name: "TrevRPCGenerator", targets: ["TrevRPCGenerator"]),
    ],
    dependencies: [
        .package(url: "https://github.com/apple/swift-protobuf", from: "1.43.0"),
        .package(url: "https://github.com/apple/swift-nio", from: "2.106.0"),
        .package(url: "https://github.com/apple/swift-log", from: "1.18.0"),
        .package(url: "https://github.com/apple/swift-nio-ssl", from: "2.38.1"),
        .package(url: "https://github.com/apple/swift-certificates", from: "1.22.0"),
        .package(url: "https://github.com/apple/swift-crypto", from: "5.2.0"),
        .package(url: "https://github.com/apple/swift-asn1", from: "1.7.6"),
        .package(url: "https://github.com/apple/swift-nio-quic", exact: "0.9.1"),
        .package(url: "https://github.com/apple/swift-nio-quic-helpers", .upToNextMinor(from: "0.1.3")),
        // swift-nio-quic's QUIC implementation, whose connection stats TrevRPCNIOQUIC reads through
        // its SPI, so pinned to the version that the swift-nio-quic pin above resolves.
        .package(url: "https://github.com/apple/swift-network-evolution", exact: "0.9.0"),
        // libzstd, built from the reference sources with their own SwiftPM manifest.
        .package(url: "https://github.com/meta/zstd", exact: "1.6.0"),
        // protovalidate for TrevRPCProtoValidate; pre-1.0, so within a minor version.
        .package(url: "https://trev.zip/llc/protovalidate-swift", .upToNextMinor(from: "0.1.1")),
    ],
    targets: [
        .target(
            name: "TrevRPC",
            dependencies: [
                .product(name: "SwiftProtobuf", package: "swift-protobuf"),
                .product(name: "libzstd", package: "zstd"),
            ],
            swiftSettings: swiftSettings
        ),
        .target(
            name: "TrevRPCNIOQUIC",
            dependencies: [
                "TrevRPC",
                .product(name: "NIOCore", package: "swift-nio"),
                .product(name: "NIOPosix", package: "swift-nio"),
                .product(name: "NIOQUIC", package: "swift-nio-quic"),
                .product(name: "NIOQUICHelpers", package: "swift-nio-quic-helpers"),
                .product(name: "Logging", package: "swift-log"),
                .product(name: "SwiftNetwork", package: "swift-network-evolution"),
            ],
            swiftSettings: swiftSettings
        ),
        .target(
            name: "TrevRPCQMux",
            dependencies: [
                "TrevRPC",
                .product(name: "NIOCore", package: "swift-nio"),
                .product(name: "NIOPosix", package: "swift-nio"),
                .product(name: "NIOSSL", package: "swift-nio-ssl"),
                .product(name: "NIOTLS", package: "swift-nio"),
            ],
            swiftSettings: swiftSettings
        ),
        // Request validation with protovalidate-swift, which checks requests against the
        // buf.validate rules of the descriptors protoc-gen-trevrpc-swift embeds.
        .target(
            name: "TrevRPCProtoValidate",
            dependencies: [
                "TrevRPC",
                .product(name: "ProtoValidate", package: "protovalidate-swift"),
            ],
            swiftSettings: swiftSettings
        ),
        .executableTarget(
            name: "protoc-gen-trevrpc-swift",
            dependencies: [
                .product(name: "SwiftProtobuf", package: "swift-protobuf"),
                .product(name: "SwiftProtobufPluginLibrary", package: "swift-protobuf"),
            ],
            swiftSettings: swiftSettings
        ),
        // protoc and protoc-gen-swift from swift-protobuf, which builds protoc from source too.
        .plugin(
            name: "TrevRPCGenerator",
            capability: .buildTool(),
            dependencies: [
                "protoc-gen-trevrpc-swift",
                .product(name: "protoc-gen-swift", package: "swift-protobuf"),
                .product(name: "protoc", package: "swift-protobuf"),
            ]
        ),
        .executableTarget(
            name: "TrevRPCInterop",
            dependencies: [
                "TrevRPC",
                "TrevRPCNIOQUIC",
                "TrevRPCQMux",
                "TrevRPCProtoValidate",
                .product(name: "SwiftProtobuf", package: "swift-protobuf"),
                .product(name: "Logging", package: "swift-log"),
            ],
            path: "interop",
            exclude: ["generate.sh"],
            swiftSettings: swiftSettings
        ),
        .target(
            name: "TestSupport",
            dependencies: [
                .product(name: "X509", package: "swift-certificates"),
                .product(name: "Crypto", package: "swift-crypto"),
                .product(name: "SwiftASN1", package: "swift-asn1"),
            ],
            path: "Tests/TestSupport",
            swiftSettings: swiftSettings
        ),
        .testTarget(
            name: "TrevRPCNIOQUICTests",
            dependencies: [
                "TestSupport",
                "TrevRPC",
                "TrevRPCNIOQUIC",
                .product(name: "NIOCore", package: "swift-nio"),
                .product(name: "NIOPosix", package: "swift-nio"),
                .product(name: "NIOQUIC", package: "swift-nio-quic"),
                .product(name: "NIOQUICHelpers", package: "swift-nio-quic-helpers"),
                .product(name: "Logging", package: "swift-log"),
                .product(name: "X509", package: "swift-certificates"),
                .product(name: "Crypto", package: "swift-crypto"),
                .product(name: "SwiftASN1", package: "swift-asn1"),
                .product(name: "SwiftProtobuf", package: "swift-protobuf"),
                .product(name: "SwiftNetwork", package: "swift-network-evolution"),
            ],
            swiftSettings: swiftSettings
        ),
        .testTarget(
            name: "TrevRPCQMuxTests",
            dependencies: [
                "TestSupport",
                "TrevRPC",
                "TrevRPCQMux",
                .product(name: "NIOCore", package: "swift-nio"),
                .product(name: "NIOEmbedded", package: "swift-nio"),
                .product(name: "NIOPosix", package: "swift-nio"),
                .product(name: "NIOSSL", package: "swift-nio-ssl"),
                .product(name: "NIOTLS", package: "swift-nio"),
            ],
            swiftSettings: swiftSettings
        ),
        .testTarget(
            name: "TrevRPCInteropTests",
            dependencies: [
                "TestSupport",
                "TrevRPCInterop",
                "TrevRPC",
                .product(name: "Crypto", package: "swift-crypto"),
            ],
            swiftSettings: swiftSettings
        ),
        // The plugin's helpers, such as the base64 of the descriptors it embeds, which TrevRPC decodes.
        .testTarget(
            name: "ProtocGenTrevRPCSwiftTests",
            dependencies: [
                "protoc-gen-trevrpc-swift",
                "TrevRPC",
            ],
            swiftSettings: swiftSettings
        ),
        // On the interop client's generated ValidatedEcho and ValidationBench methods.
        .testTarget(
            name: "TrevRPCProtoValidateTests",
            dependencies: [
                "TrevRPCInterop",
                "TrevRPC",
                "TrevRPCProtoValidate",
                .product(name: "SwiftProtobuf", package: "swift-protobuf"),
            ],
            swiftSettings: swiftSettings
        ),
        // Generated by the TrevRPCGenerator plugin from its protos/ as it builds.
        .testTarget(
            name: "TrevRPCGeneratorTests",
            dependencies: [
                "TrevRPC",
                .product(name: "SwiftProtobuf", package: "swift-protobuf"),
            ],
            swiftSettings: swiftSettings,
            plugins: ["TrevRPCGenerator"]
        ),
        .testTarget(
            name: "TrevRPCTests",
            dependencies: [
                "TrevRPC",
                .product(name: "SwiftProtobuf", package: "swift-protobuf"),
            ],
            swiftSettings: swiftSettings
        ),
    ]
)
