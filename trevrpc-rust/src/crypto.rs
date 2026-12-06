//! The cryptography behind every TLS configuration `TrevRPC` builds.
//!
//! One rustls [`CryptoProvider`] signs, verifies, exchanges keys and encrypts for the channel
//! builder's client configuration and the development certificate's server configuration, and
//! [`sha256`] hashes with it. A Cargo feature picks it:
//!
//! | Feature            | Provider                                       | Key exchange, first offered |
//! | ------------------ | ---------------------------------------------- | --------------------------- |
//! | `rind` (default)   | [rind](https://github.com/kixel-ai/rind)'s     | `X25519MLKEM768`            |
//! | `aws-lc-rs`        | rustls's on aws-lc-rs; FIPS with rustls `fips` | `X25519MLKEM768`            |
//! | `ring`             | rustls's on ring                               | rustls's, no post-quantum   |
//!
//! rustls orders ring's groups `P-384` first since 0.23.48 and `X25519` first before. The other two
//! offer `X25519` right after the hybrid group, when the provider has it (see [`provider`]).
//!
//! At least one is required. With several, which Cargo's feature unification can give, the first
//! in the table wins. The provider is fixed at compile time and never taken from rustls's
//! process-wide default, which a bare `ServerConfig::builder()` call elsewhere in the process may
//! install.
//!
//! With `aws-lc-rs`, enabling rustls's `fips` feature in the application gives a FIPS provider:
//! `trevrpc` keeps the key exchange groups that build approves, `X25519MLKEM768`, `P-384` and
//! `P-256` but not `X25519`, and only moves the hybrid group first. `TrevRPC`'s CI does not build
//! rustls's `fips` feature, which needs AWS-LC's FIPS module; that the provider's `fips()` stays
//! true was checked by hand.
//!
//! Each feature also picks Quinn's rustls integration, which needs ring or aws-lc-rs and keys
//! stateless resets and retry tokens with it. `rind` takes ring's. `TrevRPC`'s own workspace
//! patches ring with rind under ring's name; an application on `rind` that wants no ring in its
//! build can do the same in its root `Cargo.toml`, with a `ring` crate at version 0.17.999 that
//! re-exports [rind-ring](https://docs.rs/rind-ring), as `crates/ring-rind` in `TrevRPC`'s
//! repository does:
//!
//! ```toml
//! [patch.crates-io]
//! ring = { path = "ring-rind" }
//! ```
//!
//! That patch covers every build in `TrevRPC`'s workspace, its CI's `ring` builds included, so CI
//! runs the `ring` feature on rind-ring's version of ring's API, not on ring itself.
//!
//! Configurations you build yourself, for [`Server::quic_config`](crate::server::Server::quic_config)
//! or [`ChannelConfig::quic_config`](crate::client::ChannelConfig::quic_config), can start from
//! [`server_config_builder`] and [`client_config_builder`] to get the same provider. They need not:
//! `TrevRPC` accepts a configuration on any provider that supports QUIC.

use std::sync::{Arc, LazyLock};

use quinn::rustls::crypto::CryptoProvider;
use quinn::rustls::crypto::hash::{Hash, HashAlgorithm};
use quinn::rustls::{
    ClientConfig, ConfigBuilder, ServerConfig, SupportedCipherSuite, WantsVerifier,
};

#[cfg(not(any(feature = "rind", feature = "aws-lc-rs", feature = "ring")))]
compile_error!(
    "trevrpc needs a TLS crypto provider: enable its `rind` (the default), `aws-lc-rs` or `ring` \
     feature"
);

static PROVIDER: LazyLock<Arc<CryptoProvider>> = LazyLock::new(|| Arc::new(selected()));

/// rind's provider, as it comes.
#[cfg(feature = "rind")]
fn selected() -> CryptoProvider {
    #[allow(clippy::panic)] // Every operation of rind's panics on such a CPU anyway.
    match rind_rustls::default_provider() {
        Ok(provider) => provider,
        Err(missing) => panic!("{missing}"),
    }
}

/// aws-lc-rs's provider, with the hybrid group first and `X25519` second whatever rustls's
/// version and features.
#[cfg(all(feature = "aws-lc-rs", not(feature = "rind")))]
fn selected() -> CryptoProvider {
    use quinn::rustls::NamedGroup;

    let mut provider = quinn::rustls::crypto::aws_lc_rs::default_provider();
    // rustls 0.23.48 always puts the hybrid group first, and earlier releases only when some crate
    // in the build enables its `prefer-post-quantum` feature. 0.23.48 also puts P-384 before
    // X25519. A client sends key shares for the hybrid group and its X25519 component only, and a
    // rustls server without the hybrid group picks the first group in the client's order that it
    // has, so with P-384 second it would ask for a P-384 share with a HelloRetryRequest: another
    // round trip. X25519 second, as rind orders them, saves it. Reordering the provider's own
    // groups, rather than listing them, keeps the set it chose: with rustls's `fips` feature, only
    // the FIPS-approved ones, which leaves out X25519, so that the provider's `fips()` stays true.
    provider.kx_groups.sort_by_key(|group| match group.name() {
        NamedGroup::X25519MLKEM768 => 0,
        NamedGroup::X25519 => 1,
        _ => 2,
    });
    provider
}

/// ring's provider, as it comes.
#[cfg(all(feature = "ring", not(any(feature = "rind", feature = "aws-lc-rs"))))]
fn selected() -> CryptoProvider {
    // rustls 0.23.48 deprecates ring's provider for having no post-quantum key exchange, which the
    // `ring` feature documents. Not `expect`: an application that locks an earlier rustls would
    // get an unfulfilled expectation.
    #[allow(deprecated)]
    quinn::rustls::crypto::ring::default_provider()
}

/// The provider's SHA-256, which every TLS 1.3 provider has: RFC 8446 requires
/// `TLS_AES_128_GCM_SHA256`.
static SHA256: LazyLock<&'static dyn Hash> = LazyLock::new(|| {
    #[allow(clippy::expect_used)] // Each provider is tested below.
    PROVIDER
        .cipher_suites
        .iter()
        .filter_map(SupportedCipherSuite::tls13)
        .map(|suite| suite.common.hash_provider)
        .find(|hash| hash.algorithm() == HashAlgorithm::SHA256)
        .expect("the crypto provider has a TLS 1.3 cipher suite on SHA-256")
});

/// The crypto provider of every TLS configuration `TrevRPC` builds, which the crypto provider
/// feature picks (see the [module documentation](self)).
///
/// With `rind` and `aws-lc-rs`, it offers the hybrid post-quantum key exchange `X25519MLKEM768`
/// first and falls back to `X25519` and then `P-256` and `P-384` with peers that lack it (with
/// `aws-lc-rs`, `P-256` and `P-384` in rustls's order: `P-384` first since rustls 0.23.48), or to
/// `P-384` and `P-256` only in a FIPS build of `aws-lc-rs`. A client that offers `X25519MLKEM768`
/// alongside `X25519` also sends an `X25519` key share, so a server without the hybrid group picks
/// `X25519` without another round trip. With `ring`, it offers rustls's classical groups in
/// rustls's order, `P-384` first since 0.23.48, and sends a key share for the first.
///
/// # Panics
///
/// With `rind`, on a CPU without a feature rind requires, which only an aarch64 CPU without NEON
/// lacks: any `x86_64` CPU runs it.
#[must_use]
pub fn provider() -> Arc<CryptoProvider> {
    Arc::clone(&PROVIDER)
}

/// A server configuration builder on [`provider`] with rustls's safe default protocol versions,
/// TLS 1.3 and 1.2, waiting for a client certificate verifier.
///
/// # Panics
///
/// As [`provider`] does. Otherwise only if [`provider`] had no cipher suite for either version,
/// which a test rules out.
#[must_use]
pub fn server_config_builder() -> ConfigBuilder<ServerConfig, WantsVerifier> {
    #[allow(clippy::expect_used)] // The provider is fixed and its suites are tested below.
    ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .expect("the crypto provider supports TLS 1.3")
}

/// A client configuration builder on [`provider`] with rustls's safe default protocol versions,
/// TLS 1.3 and 1.2, waiting for a server certificate verifier or root certificates.
///
/// # Panics
///
/// As [`provider`] does. Otherwise only if [`provider`] had no cipher suite for either version,
/// which a test rules out.
#[must_use]
pub fn client_config_builder() -> ConfigBuilder<ClientConfig, WantsVerifier> {
    #[allow(clippy::expect_used)] // The provider is fixed and its suites are tested below.
    ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .expect("the crypto provider supports TLS 1.3")
}

/// The SHA-256 digest of `data` from [`provider`]'s library, such as a certificate's hash for the
/// `WebTransport` `serverCertificateHashes` option.
///
/// # Panics
///
/// As [`provider`] does.
#[must_use]
pub fn sha256(data: &[u8]) -> [u8; 32] {
    let output = SHA256.hash(data);
    let mut hash = [0; 32];
    // A SHA-256 digest is always 32 bytes; zipping copies them without a panicking length check.
    for (out, byte) in hash.iter_mut().zip(output.as_ref()) {
        *out = *byte;
    }
    hash
}

#[cfg(test)]
mod tests {
    use quinn::rustls::NamedGroup;

    use super::*;

    #[test]
    fn builders_support_tls_1_3() {
        let server = server_config_builder()
            .with_no_client_auth()
            .with_cert_resolver(Arc::new(
                quinn::rustls::server::ResolvesServerCertUsingSni::new(),
            ));
        assert!(
            server
                .crypto_provider()
                .cipher_suites
                .iter()
                .any(|suite| suite.version() == &quinn::rustls::version::TLS13)
        );
        let client = client_config_builder()
            .with_root_certificates(quinn::rustls::RootCertStore::empty())
            .with_no_client_auth();
        assert!(Arc::ptr_eq(client.crypto_provider(), &provider()));
    }

    fn names(provider: &CryptoProvider) -> Vec<NamedGroup> {
        provider
            .kx_groups
            .iter()
            .map(|group| group.name())
            .collect()
    }

    /// The key exchange groups the selected provider offers, in order.
    #[cfg(feature = "rind")]
    fn expected_groups() -> Vec<NamedGroup> {
        vec![
            NamedGroup::X25519MLKEM768,
            NamedGroup::X25519,
            NamedGroup::secp256r1,
            NamedGroup::secp384r1,
        ]
    }

    /// aws-lc-rs's default provider's groups, whichever they are (a FIPS build leaves out
    /// `X25519`), with the hybrid group first, `X25519` second when the provider has it, and the
    /// rest in their order. Comparing with the default provider keeps the provider's `fips()`,
    /// which needs every group approved, equal to the default's; `TrevRPC`'s CI does not build
    /// rustls's `fips` feature, so it never sees the groups differ.
    #[cfg(all(feature = "aws-lc-rs", not(feature = "rind")))]
    fn expected_groups() -> Vec<NamedGroup> {
        let default = names(&quinn::rustls::crypto::aws_lc_rs::default_provider());
        let mut groups = vec![NamedGroup::X25519MLKEM768];
        if default.contains(&NamedGroup::X25519) {
            groups.push(NamedGroup::X25519);
        }
        groups.extend(
            default
                .into_iter()
                .filter(|name| *name != NamedGroup::X25519MLKEM768 && *name != NamedGroup::X25519),
        );
        groups
    }

    #[cfg(any(feature = "rind", feature = "aws-lc-rs"))]
    #[test]
    fn offers_the_selected_providers_groups_in_order() {
        assert_eq!(names(&provider()), expected_groups());
    }

    /// With aws-lc-rs and without rustls's `fips` feature, which CI builds, the hybrid group's
    /// `X25519` component comes right after it, so a server without the hybrid group can pick the
    /// share the client sent.
    #[cfg(all(feature = "aws-lc-rs", not(feature = "rind")))]
    #[test]
    fn offers_x25519_right_after_the_hybrid_group() {
        if provider().fips() {
            return;
        }
        assert_eq!(
            names(&provider())[..2],
            [NamedGroup::X25519MLKEM768, NamedGroup::X25519]
        );
    }

    /// ring's provider offers ring's three classical groups and no post-quantum one, in rustls's
    /// order, which changed in 0.23.48.
    #[cfg(not(any(feature = "rind", feature = "aws-lc-rs")))]
    #[test]
    fn offers_rings_classical_groups() {
        let mut groups: Vec<u16> = names(&provider()).into_iter().map(u16::from).collect();
        groups.sort_unstable();
        let mut expected: Vec<u16> = [
            NamedGroup::X25519,
            NamedGroup::secp256r1,
            NamedGroup::secp384r1,
        ]
        .into_iter()
        .map(u16::from)
        .collect();
        expected.sort_unstable();
        assert_eq!(groups, expected);
    }

    #[cfg(all(feature = "aws-lc-rs", not(feature = "rind")))]
    #[test]
    fn is_fips_exactly_when_the_aws_lc_rs_default_is() {
        assert_eq!(
            provider().fips(),
            quinn::rustls::crypto::aws_lc_rs::default_provider().fips()
        );
    }

    #[test]
    fn sha256_matches_the_test_vector() {
        // FIPS 180-2, appendix B.1: SHA-256("abc").
        assert_eq!(
            sha256(b"abc"),
            [
                0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae,
                0x22, 0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61,
                0xf2, 0x00, 0x15, 0xad,
            ]
        );
    }
}
