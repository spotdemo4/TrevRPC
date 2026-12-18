//! `EarlyDataEcho`, whose one method takes 0-RTT early data, and the `early-data` scenario; see
//! `interop/README.md`.

use std::sync::Arc;
use std::time::Duration;

use quinn::rustls;
use rustls::client::{
    ClientSessionMemoryCache, ClientSessionStore, Resumption, Tls12ClientSessionValue,
    Tls13ClientSessionValue,
};
use rustls::pki_types::ServerName;
use tokio::sync::Notify;
use trevrpc::client::{Channel, ChannelConfig, TransportPolicy};
use trevrpc::server::RequestContext;
use trevrpc::{Metadata, Status};

use crate::client::{self, Scenario, expect_response};
use crate::proto::{EarlyDataEcho, EarlyDataEchoClient, EchoRequest, EchoResponse};
use crate::server::answer_header;
use crate::{BoxError, Flags, connect};

/// The trailing metadata key that says whether the call ran from early data.
const EARLY_DATA_METADATA_KEY: &str = "interop-early-data";
/// How long the scenario waits for the server's session ticket, which follows the handshake.
const TICKET_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct EarlyDataEchoService;

#[trevrpc::async_trait]
impl EarlyDataEcho for EarlyDataEchoService {
    /// Echoes the message, like `Echo.Unary`, and reports in the trailing metadata
    /// `interop-early-data` whether the call ran from 0-RTT early data: `1` if it did, `0` if not.
    async fn unary(
        &self,
        context: RequestContext,
        request: EchoRequest,
    ) -> Result<EchoResponse, Status> {
        answer_header(&context)?;
        let early = if context.early_data() { "1" } else { "0" };
        context.set_response_metadata(EARLY_DATA_METADATA_KEY, early)?;
        Ok(EchoResponse {
            message: request.message,
            index: 0,
        })
    }
}

/// A client session store that signals each session ticket it receives.
#[derive(Debug)]
struct SignalledTickets {
    store: ClientSessionMemoryCache,
    /// Holds a permit once a ticket arrived, even before anything waits for it.
    ticket: Notify,
}

impl ClientSessionStore for SignalledTickets {
    fn set_kx_hint(&self, server_name: ServerName<'static>, group: rustls::NamedGroup) {
        self.store.set_kx_hint(server_name, group);
    }

    fn kx_hint(&self, server_name: &ServerName<'_>) -> Option<rustls::NamedGroup> {
        self.store.kx_hint(server_name)
    }

    fn set_tls12_session(&self, server_name: ServerName<'static>, value: Tls12ClientSessionValue) {
        self.store.set_tls12_session(server_name, value);
    }

    fn tls12_session(&self, server_name: &ServerName<'_>) -> Option<Tls12ClientSessionValue> {
        self.store.tls12_session(server_name)
    }

    fn remove_tls12_session(&self, server_name: &ServerName<'static>) {
        self.store.remove_tls12_session(server_name);
    }

    fn insert_tls13_ticket(
        &self,
        server_name: ServerName<'static>,
        value: Tls13ClientSessionValue,
    ) {
        self.store.insert_tls13_ticket(server_name, value);
        self.ticket.notify_one();
    }

    fn take_tls13_ticket(
        &self,
        server_name: &ServerName<'static>,
    ) -> Option<Tls13ClientSessionValue> {
        self.store.take_tls13_ticket(server_name)
    }
}

/// The `early-data` scenario. Without `--early-addr`, one call on the scenarios' own channel,
/// which sends no early data. With it, two connections to that address, the second of which
/// resumes the first's session and sends its call as 0-RTT early data.
pub(crate) async fn scenario(flags: &Flags, client: &EarlyDataEchoClient<Channel>) -> Scenario {
    if flags.get("early-addr").is_none() {
        return call(client, "late", false).await;
    }
    let tls = connect::tls_config(flags).map_err(|error| error.to_string())?;
    let sessions = Arc::new(SignalledTickets {
        store: ClientSessionMemoryCache::new(4),
        ticket: Notify::new(),
    });
    let mut tls = tls;
    tls.resumption = Resumption::store(Arc::<SignalledTickets>::clone(&sessions));

    let first = dial(flags, &tls)
        .await
        .map_err(|error| format!("first connection: {error}"))?;
    let outcome = async {
        call(&first.0, "prime", false).await?;
        // The server sends the ticket after the handshake.
        tokio::time::timeout(TICKET_TIMEOUT, sessions.ticket.notified())
            .await
            .map_err(|_| "no session ticket arrived".to_owned())
    }
    .await
    .map_err(|error| format!("first connection: {error}"));
    first.1.close();
    first.2.wait_idle().await;
    outcome?;

    let second = dial(flags, &tls)
        .await
        .map_err(|error| format!("resumed connection: {error}"))?;
    let outcome = call(&second.0, "early", true)
        .await
        .map_err(|error| format!("resumed connection: {error}"));
    second.1.close();
    second.2.wait_idle().await;
    outcome
}

/// Dials the QUIC-only channel to `--early-addr`, with early data on and `tls`'s session store,
/// and returns its client, the channel and its endpoint.
async fn dial(
    flags: &Flags,
    tls: &rustls::ClientConfig,
) -> Result<(EarlyDataEchoClient<Channel>, Channel, quinn::Endpoint), BoxError> {
    let addr = connect::resolve(flags, "early-addr").await?;
    let config = ChannelConfig::new()
        .with_compression(connect::compression(flags)?)
        .with_transport_policy(TransportPolicy::QuicOnly)
        .with_early_data(true);
    let endpoint = connect::client_endpoint(addr, &config, tls.clone())?;
    let channel =
        Channel::connect_with_config(endpoint.clone(), addr, connect::server_name(flags), config)
            .await?;
    Ok((EarlyDataEchoClient::new(channel.clone()), channel, endpoint))
}

/// Calls `EarlyDataEcho.Unary` with `message`, and checks the echo and that the server says it ran
/// from early data exactly when `early`.
async fn call(client: &EarlyDataEchoClient<Channel>, message: &str, early: bool) -> Scenario {
    let response = client
        .unary(&EchoRequest {
            message: message.to_owned(),
            ..EchoRequest::default()
        })
        .options(|_| client::options())
        .with_response()
        .await
        .map_err(client::rpc)?;
    expect_response(response.message(), message, 0)?;
    let expected = Metadata::from([(
        EARLY_DATA_METADATA_KEY.to_owned(),
        if early { b"1".to_vec() } else { b"0".to_vec() },
    )]);
    if response.metadata() == &expected {
        Ok(())
    } else {
        Err(format!(
            "expected trailing metadata {expected:?}, got {:?}",
            response.metadata()
        ))
    }
}
