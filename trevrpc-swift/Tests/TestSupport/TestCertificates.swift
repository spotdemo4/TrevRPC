// What the test targets share: a CA and a server certificate it issues, written as PEM files.

import Crypto
import Foundation
import SwiftASN1
import X509

/// A CA and a server certificate it issues for 127.0.0.1 and localhost, written as PEM files that
/// go when it does.
public final class TestCertificates {
    private let directory: URL
    /// The CA, which clients trust.
    public let ca: String
    /// The server certificate.
    public let chain: String
    /// The server certificate's key.
    public let key: String

    public init() throws {
        directory = FileManager.default.temporaryDirectory.appendingPathComponent("trevrpc-\(UUID())")
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let now = Date()
        let caKey = Certificate.PrivateKey(P256.Signing.PrivateKey())
        let caName = try DistinguishedName { CommonName("TrevRPC test CA") }
        let caCertificate = try Certificate(
            version: .v3,
            serialNumber: Certificate.SerialNumber(),
            publicKey: caKey.publicKey,
            notValidBefore: now.addingTimeInterval(-60),
            notValidAfter: now.addingTimeInterval(3600),
            issuer: caName,
            subject: caName,
            signatureAlgorithm: .ecdsaWithSHA256,
            extensions: try Certificate.Extensions {
                Critical(BasicConstraints.isCertificateAuthority(maxPathLength: nil))
                Critical(KeyUsage(keyCertSign: true, cRLSign: true))
            },
            issuerPrivateKey: caKey
        )
        let serverKey = P256.Signing.PrivateKey()
        let serverCertificate = try Certificate(
            version: .v3,
            serialNumber: Certificate.SerialNumber(),
            publicKey: Certificate.PrivateKey(serverKey).publicKey,
            notValidBefore: now.addingTimeInterval(-60),
            notValidAfter: now.addingTimeInterval(3600),
            issuer: caName,
            subject: try DistinguishedName { CommonName("localhost") },
            signatureAlgorithm: .ecdsaWithSHA256,
            extensions: try Certificate.Extensions {
                BasicConstraints.notCertificateAuthority
                try ExtendedKeyUsage([.serverAuth])
                SubjectAlternativeNames([
                    .dnsName("localhost"), .ipAddress(ASN1OctetString(contentBytes: [127, 0, 0, 1])),
                ])
            },
            issuerPrivateKey: caKey
        )
        func pem(_ certificate: Certificate) throws -> String {
            var serializer = DER.Serializer()
            try serializer.serialize(certificate)
            return PEMDocument(type: "CERTIFICATE", derBytes: serializer.serializedBytes).pemString
        }
        ca = directory.appendingPathComponent("ca.pem").path
        chain = directory.appendingPathComponent("cert.pem").path
        key = directory.appendingPathComponent("key.pem").path
        try pem(caCertificate).write(toFile: ca, atomically: true, encoding: .utf8)
        try pem(serverCertificate).write(toFile: chain, atomically: true, encoding: .utf8)
        try serverKey.pemRepresentation.write(toFile: key, atomically: true, encoding: .utf8)
    }

    deinit {
        try? FileManager.default.removeItem(at: directory)
    }
}
