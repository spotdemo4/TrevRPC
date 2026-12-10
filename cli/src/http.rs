//! The HTTP client of the buf Schema Registry and of Maven Central.

use std::sync::Arc;
use std::time::Duration;

/// An agent with rustls, rind's crypto provider and the Mozilla roots, which a static executable
/// carries, that returns error statuses as responses rather than errors.
pub fn agent() -> ureq::Agent {
    let tls = ureq::tls::TlsConfig::builder()
        .provider(ureq::tls::TlsProvider::Rustls)
        .root_certs(ureq::tls::RootCerts::WebPki)
        .unversioned_rustls_crypto_provider(Arc::new(rind_rustls::default_provider()))
        .build();
    ureq::Agent::config_builder()
        .tls_config(tls)
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(120)))
        .user_agent(concat!("trevrpc/", env!("CARGO_PKG_VERSION")))
        .build()
        .new_agent()
}
