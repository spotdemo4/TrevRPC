// The TrevRPCGenerator build plugin generates this target's messages and clients from protos/ as
// part of the build: these tests compile against what it generated, and check that the method
// options of protos/echo/echo.proto, which imports trevrpc/options.proto, reached the descriptors.

import SwiftProtobuf
import Testing
import TrevRPC

@Test func generatedMessagesUseImportedAndWellKnownTypes() throws {
    var request = Fixture_Echo_Request()
    request.text = Fixture_Shared_Text.with { $0.value = "hi" }
    request.sent = Google_Protobuf_Timestamp(seconds: 1, nanos: 2)
    let decoded = try Fixture_Echo_Request(serializedBytes: try request.serializedBytes() as [UInt8])
    #expect(decoded == request)
}

@Test func generatedDescriptorsCarryTheMethodOptions() {
    let say = Fixture_Echo_Echo.say
    #expect(say.path == "/fixture.echo.Echo/Say")
    #expect(say.kind == .unary)
    #expect(say.compression == .message)
    let track = Fixture_Echo_Echo.track
    #expect(track.kind == .bidiStreaming)
    #expect(track.requestDelivery == .unreliable)
    #expect(track.responseDelivery == .reliable)
}

@Test func generatedClientIsPublic() {
    // protos/trevrpc-swift-config.json makes the generated code public.
    let make: (TrevRPC.Channel) -> Fixture_Echo_EchoClient = Fixture_Echo_EchoClient.init
    _ = make
}
