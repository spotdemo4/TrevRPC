// The base64 protoc-gen-trevrpc-swift embeds descriptor sets in, against RFC 4648's test vectors and
// TrevRPC's decoder, for every length modulo 3.

import Testing

@testable import TrevRPC
@testable import protoc_gen_trevrpc_swift

@Suite struct Base64Tests {
    @Test func encodesTheRFCTestVectors() {
        let vectors = [
            ("", ""), ("f", "Zg=="), ("fo", "Zm8="), ("foo", "Zm9v"), ("foob", "Zm9vYg=="), ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ]
        for (plain, encoded) in vectors {
            #expect(base64(Array(plain.utf8)) == encoded, "\(plain)")
        }
        #expect(base64([0xFB, 0xFF, 0xBF]) == "+/+/")
    }

    @Test func roundTripsThroughTheRuntimesDecoderAtEveryLength() {
        // Lengths 0 to 3 modulo 3, with every byte value in every position of a group of three.
        for length in 0...770 {
            let bytes = (0..<length).map { UInt8(truncatingIfNeeded: $0 &* 31 &+ length) }
            let encoded = base64(bytes)
            #expect(encoded.utf8.count == (length + 2) / 3 * 4)
            #expect(decodeBase64(Array(encoded.utf8)) == bytes, "length \(length)")
        }
    }
}
