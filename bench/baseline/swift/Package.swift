// swift-tools-version: 6.2
// The grpc-swift baseline of TrevRPC's load benchmarks (see README.md): a load client for the
// interop Echo service over gRPC with grpc-swift 2 on its HTTP/2 transport for swift-nio. It does
// not depend on TrevRPC. The generated code in Sources/BaselineBench/gen comes from the
// protoc-gen-swift and protoc-gen-grpc-swift-2 products of the dependencies (see generate.sh).

import PackageDescription

let package = Package(
    name: "trevrpc-bench-baseline-swift",
    // grpc-swift 2's APIs are available from these releases of Apple's platforms.
    platforms: [.macOS(.v15), .iOS(.v18), .tvOS(.v18), .visionOS(.v2), .watchOS(.v11)],
    products: [
        .executable(name: "trevrpc-bench-baseline-swift", targets: ["BaselineBench"])
    ],
    dependencies: [
        .package(url: "https://github.com/grpc/grpc-swift-2", from: "2.4.4"),
        .package(url: "https://github.com/grpc/grpc-swift-nio-transport", from: "2.13.3"),
        .package(url: "https://github.com/grpc/grpc-swift-protobuf", from: "2.5.0"),
        .package(url: "https://github.com/apple/swift-protobuf", from: "1.43.0"),
        .package(url: "https://github.com/apple/swift-nio", from: "2.106.1"),
        // SHA-256 for the payload test, which grpc-swift's transport already depends on.
        .package(url: "https://github.com/apple/swift-crypto", from: "5.3.0"),
    ],
    targets: [
        .executableTarget(
            name: "BaselineBench",
            dependencies: [
                .product(name: "GRPCCore", package: "grpc-swift-2"),
                .product(name: "GRPCNIOTransportHTTP2", package: "grpc-swift-nio-transport"),
                .product(name: "GRPCProtobuf", package: "grpc-swift-protobuf"),
                .product(name: "SwiftProtobuf", package: "swift-protobuf"),
                .product(name: "NIOCore", package: "swift-nio"),
            ]
        ),
        .testTarget(
            name: "BaselineBenchTests",
            dependencies: [
                "BaselineBench",
                .product(name: "Crypto", package: "swift-crypto"),
            ]
        ),
    ]
)
