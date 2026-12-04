//! Connection flags shared by the `client` and `bench` subcommands.

use std::net::SocketAddr;

use quinn::rustls::pki_types::CertificateDer;
use quinn::rustls::pki_types::pem::PemObject;
use trevrpc::Code;
use trevrpc::client::{Channel, ChannelConfig, TransportPolicy};

use crate::{BoxError, Flags};

/// The TLS server name to verify, `localhost` unless `--server-name` says otherwise.
pub fn server_name(flags: &Flags) -> &str {
    flags.get("server-name").unwrap_or("localhost")
}

/// Resolves the address in the required flag `name` to its first socket address.
pub async fn resolve(flags: &Flags, name: &str) -> Result<SocketAddr, BoxError> {
    tokio::net::lookup_host(flags.require(name)?)
        .await?
        .next()
        .ok_or_else(|| format!("--{name} did not resolve to an address").into())
}

/// TLS settings that trust the certificates in the `--ca` PEM file.
pub fn tls_config(flags: &Flags) -> Result<quinn::rustls::ClientConfig, BoxError> {
    let mut roots = quinn::rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(flags.require("ca")?)? {
        roots.add(cert?)?;
    }
    Ok(trevrpc::crypto::client_config_builder()
        .with_root_certificates(roots)
        .with_no_client_auth())
}

/// Connects a channel as `--transport` (quic, tcp or auto), `--addr`, `--tcp-addr` and
/// `--dictionary` ask, and returns it with its endpoint.
pub async fn channel(flags: &Flags) -> Result<(Channel, quinn::Endpoint), BoxError> {
    channel_with(flags, |config| config).await
}

/// Connects a channel like [`channel`], with the configuration `configure` makes of the flags'.
pub async fn channel_with(
    flags: &Flags,
    configure: impl FnOnce(ChannelConfig) -> ChannelConfig,
) -> Result<(Channel, quinn::Endpoint), BoxError> {
    let server_name = server_name(flags);
    let addr = resolve(flags, "addr").await?;
    let tls = tls_config(flags)?;
    let policy = match flags.get("transport").unwrap_or("quic") {
        "quic" => TransportPolicy::QuicOnly,
        "tcp" => TransportPolicy::TcpOnly,
        "auto" => TransportPolicy::Auto,
        other => return Err(format!("unknown --transport {other:?}").into()),
    };
    let mut config = ChannelConfig::new()
        .with_compression(compression(flags)?)
        .with_transport_policy(policy)
        .with_tcp_fallback(tls.clone());
    if flags.get("tcp-addr").is_some() {
        config = config.with_tcp_addr(resolve(flags, "tcp-addr").await?);
    }
    if let Some(connections) = flags.get("min-quic-connections") {
        config = config.with_min_quic_connections(
            connections
                .parse()
                .map_err(|_| format!("invalid --min-quic-connections {connections:?}"))?,
        );
    }
    let config = configure(config);
    let endpoint = client_endpoint(addr, &config, tls)?;
    let channel = Channel::connect_with_config(endpoint.clone(), addr, server_name, config)
        .await
        .map_err(|error| -> BoxError {
            if is_connect_failure(&error) {
                format!("could not connect to {addr}: {error}").into()
            } else {
                error.into()
            }
        })?;
    Ok((channel, endpoint))
}

/// Whether a connect error is the network connect failing or running out of time, after which
/// `bench/run.py` runs a bench client again: a transport error, such as a refused connection, or
/// a status that says the server was unavailable or the connect ran out of time. Anything else,
/// such as an invalid compression or connection metadata setting, fails the same way every time.
fn is_connect_failure(error: &trevrpc::Error) -> bool {
    match error {
        trevrpc::Error::Transport(_) => true,
        trevrpc::Error::Status(status) => matches!(
            status.code(),
            Code::Unavailable | Code::DeadlineExceeded | Code::Cancelled
        ),
        _ => false,
    }
}

/// A client QUIC endpoint bound to the unspecified address of `remote`'s family.
pub fn client_endpoint(
    remote: SocketAddr,
    config: &ChannelConfig,
    tls: quinn::rustls::ClientConfig,
) -> Result<quinn::Endpoint, BoxError> {
    let bind: SocketAddr = if remote.is_ipv6() {
        (std::net::Ipv6Addr::UNSPECIFIED, 0).into()
    } else {
        (std::net::Ipv4Addr::UNSPECIFIED, 0).into()
    };
    let mut endpoint = trevrpc::udp::client_endpoint(bind)?;
    endpoint.set_default_client_config(config.quic_config(tls)?);
    Ok(endpoint)
}

/// The message types the interop compression dictionary compresses.
const MESSAGE_TYPES: [&str; 2] = [
    "trevrpc.interop.v1.EchoRequest",
    "trevrpc.interop.v1.EchoResponse",
];

/// The compression configured by `--dictionary`: its dictionary for the Echo messages, or none.
pub fn compression(flags: &Flags) -> Result<trevrpc::Compression, BoxError> {
    let mut compression = trevrpc::Compression::new();
    if let Some(path) = flags.get("dictionary") {
        compression = compression.with_dictionary(
            trevrpc::Dictionary::new(std::fs::read(path)?).with_messages(MESSAGE_TYPES),
        );
    }
    Ok(compression)
}
