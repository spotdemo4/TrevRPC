//// Certificates from an ACME certificate authority, such as Let's Encrypt,
//// validated through the TLS-ALPN-01 challenge of the TLS server that
//// presents them, and renewed before they expire. See the `autocert`
//// Erlang module for the details.
////
//// With a TrevRPC server, whose TCP listener answers the challenge:
////
//// ```gleam
//// let assert Ok(manager) =
////   manager.start(
////     manager.Config(
////       ..manager.config(["api.example.com"]),
////       contact: ["mailto:ops@example.com"],
////       cache_dir: Some("/var/lib/myapp/acme"),
////       accept_tos: True,
////     ),
////   )
//// let resolve = fn(hello: server.Hello) {
////   manager.certificate(manager, hello.server_name, hello.acme_challenge)
////   |> result.try(fn(certificate) {
////     server.certificate_from_dynamic(certificate) |> result.replace_error(Nil)
////   })
//// }
//// server.Config(
////   ..server.config(443, "", "", routes),
////   certificate: Some(resolve),
////   acme_tls_alpn: True,
//// )
//// ```

import gleam/dynamic.{type Dynamic}
import gleam/option.{type Option, None}

/// A running manager, which orders, keeps and renews one certificate for
/// its domains.
pub type Manager

/// Let's Encrypt's production ACME directory, the default.
pub const lets_encrypt = "https://acme-v02.api.letsencrypt.org/directory"

/// Let's Encrypt's staging ACME directory, whose certificates no client
/// trusts, for trying a deployment out without its production rate limits.
pub const lets_encrypt_staging =
  "https://acme-staging-v02.api.letsencrypt.org/directory"

pub type Config {
  Config(
    /// The DNS names the certificate covers, which the certificate
    /// authority validates over TCP on port 443 of each.
    domains: List(String),
    /// The account's contact URIs, such as `mailto:ops@example.com`.
    contact: List(String),
    /// The certificate authority's ACME directory URL.
    directory: String,
    /// Where the account key and the certificate are kept across restarts.
    /// Without one, a restart registers a new account and orders a new
    /// certificate, which counts against the certificate authority's rate
    /// limits.
    cache_dir: Option(String),
    /// A PEM file of the certificates that verify the directory, in place
    /// of the OS's trusted certificates, as for a test certificate
    /// authority.
    directory_ca_file: Option(String),
    /// The seconds before expiry a certificate is renewed when the
    /// certificate authority suggests no renewal window; a third of its
    /// lifetime if that is less.
    renew_before: Int,
    /// Must be `True`, which agrees to the certificate authority's terms of
    /// service.
    accept_tos: Bool,
  )
}

/// A configuration for `domains` with Let's Encrypt, renewing 30 days
/// before expiry, which still has to accept the terms of service.
pub fn config(domains: List(String)) -> Config {
  Config(
    domains:,
    contact: [],
    directory: lets_encrypt,
    cache_dir: None,
    directory_ca_file: None,
    renew_before: 30 * 86_400,
    accept_tos: False,
  )
}

/// Starts a manager, linked to the calling process. It loads the account
/// key and the certificate from the cache, and orders a certificate at once
/// if it has none. An error says what is wrong, such as an option or a
/// cache directory it cannot write.
@external(erlang, "autocert_gleam_ffi", "start")
pub fn start(config: Config) -> Result(Manager, String)

/// The certificate of a handshake for `server_name`, or the challenge
/// certificate of a TLS-ALPN-01 one, as an Erlang map of the certificate,
/// its chain and its key, which TrevRPC's `server.certificate_from_dynamic`
/// takes. It reads the manager's table without a call. `Error(Nil)` until
/// the first certificate is issued, for another name than the domains, and
/// once the manager has stopped.
@external(erlang, "autocert_gleam_ffi", "certificate")
pub fn certificate(
  manager: Manager,
  server_name: Option(String),
  acme_challenge: Bool,
) -> Result(Dynamic, Nil)

/// Stops the manager. Stopping one that is already stopped does nothing.
@external(erlang, "autocert_gleam_ffi", "stop")
pub fn stop(manager: Manager) -> Nil
