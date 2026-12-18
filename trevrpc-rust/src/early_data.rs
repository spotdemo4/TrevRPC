//! 0-RTT early data: a client that resumes a session sends calls before the handshake completes,
//! one round trip sooner. Anyone on the path can replay early data, and it is not forward secret,
//! so only the methods the schema opts in may run from it: those with the `early_data` method
//! option, which generated code passes as [`Call::early_data`](crate::client::Call::early_data)
//! and [`RouteOptions::with_early_data`](crate::server::RouteOptions::with_early_data).
//!
//! The server enforces it with its own routes, whatever the client claims: a call whose route
//! does not take early data waits until the handshake of its connection completes. A replayed
//! flight never completes the handshake, since the attacker does not hold the keys, so a replayed
//! call of any other method never runs.

use std::fmt;
use std::sync::{Arc, OnceLock};

use futures_util::FutureExt as _;
use futures_util::future::Shared;

use crate::{Error, Status};

/// The message of the `Unavailable` status of a stream that the server's rejection of 0-RTT
/// discarded, which the server never saw.
pub const EARLY_DATA_REJECTED: &str = "transport unavailable: 0-RTT rejected";

/// Whether `error` failed a stream that the server's rejection of 0-RTT discarded.
pub fn rejected_early(error: &Error) -> bool {
    let status = error.status();
    status.code() == crate::Code::Unavailable && status.message() == EARLY_DATA_REJECTED
}

/// How the handshake of a connection that may carry 0-RTT early data settled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EarlyOutcome {
    /// It completed, and the server accepted the early data. On a server, quinn says nothing
    /// about early data, so this and [`EarlyOutcome::Rejected`] both mean the handshake completed.
    Accepted,
    /// It completed, and the server rejected the early data: the client's streams opened before
    /// are gone, and the server never saw them.
    Rejected,
    /// The connection failed first.
    Failed,
}

/// The handshake of a QUIC connection that may carry 0-RTT early data, as quinn sees it.
///
/// quinn resolves [`quinn::ZeroRttAccepted`] in the pass of the connection's driver that
/// completes the handshake, which holds the connection's lock until it has, so polling the future
/// once is exact: a stream that only the completed handshake let in, such as one a client opened
/// with 1-RTT keys, is never accepted before the handshake shows as completed. A task that waited
/// for the future to set a flag could run after such a stream was read (#1203).
#[derive(Clone)]
struct Handshake {
    connection: quinn::Connection,
    accepted: Shared<quinn::ZeroRttAccepted>,
    /// The outcome, once seen, which a later failure of the connection does not change.
    settled: Arc<OnceLock<EarlyOutcome>>,
}

impl Handshake {
    fn new(connection: &quinn::Connection, accepted: quinn::ZeroRttAccepted) -> Self {
        Self {
            connection: connection.clone(),
            accepted: accepted.shared(),
            settled: Arc::new(OnceLock::new()),
        }
    }

    /// How the handshake settled, without waiting; `None` while it runs.
    fn now(&self) -> Option<EarlyOutcome> {
        if let Some(&outcome) = self.settled.get() {
            return Some(outcome);
        }
        self.accepted
            .clone()
            .now_or_never()
            .map(|accepted| self.settle(accepted))
    }

    /// Waits until the handshake settles.
    async fn settled(&self) -> EarlyOutcome {
        if let Some(&outcome) = self.settled.get() {
            return outcome;
        }
        let accepted = self.accepted.clone().await;
        self.settle(accepted)
    }

    /// Records the outcome of the handshake, whose future resolved to `accepted`.
    fn settle(&self, accepted: bool) -> EarlyOutcome {
        *self.settled.get_or_init(|| {
            // quinn resolves the future to false when the connection failed first, as for a
            // rejection, after recording why it failed.
            match (accepted, self.connection.close_reason().is_some()) {
                (true, _) => EarlyOutcome::Accepted,
                (false, false) => EarlyOutcome::Rejected,
                (false, true) => EarlyOutcome::Failed,
            }
        })
    }

    /// Waits until the handshake settles, and fails when the connection failed first.
    async fn wait(&self) -> crate::Result<EarlyOutcome> {
        match self.settled().await {
            EarlyOutcome::Failed => Err(Error::from(Status::unavailable(
                "transport unavailable: the QUIC handshake failed",
            ))),
            outcome => Ok(outcome),
        }
    }
}

impl fmt::Debug for Handshake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handshake")
            .field("outcome", &self.now())
            .finish_non_exhaustive()
    }
}

/// The handshake of a server connection that may carry 0-RTT early data: the calls of routes that
/// do not take early data wait for it.
#[derive(Clone, Debug)]
pub struct HandshakeGate(Handshake);

impl HandshakeGate {
    /// Watches the handshake of `connection`, a 0.5-RTT connection, which `handshake` resolves.
    pub fn new(connection: &quinn::Connection, handshake: quinn::ZeroRttAccepted) -> Self {
        Self(Handshake::new(connection, handshake))
    }

    /// Whether the handshake has completed, without waiting.
    pub fn is_completed(&self) -> bool {
        matches!(
            self.0.now(),
            Some(EarlyOutcome::Accepted | EarlyOutcome::Rejected)
        )
    }

    /// Waits until the handshake completes, and fails when the connection failed first.
    pub async fn completed(&self) -> crate::Result<()> {
        self.0.wait().await.map(|_| ())
    }
}

/// The handshake of a client connection that holds 0-RTT keys. Calls that may not go early wait
/// for it to settle; so do the early calls that failed, to learn whether the server rejected 0-RTT.
#[derive(Clone, Debug)]
pub struct EarlyHandshake(Handshake);

impl EarlyHandshake {
    /// Watches the handshake of `connection`, which `accepted` resolves.
    pub fn new(connection: &quinn::Connection, accepted: quinn::ZeroRttAccepted) -> Self {
        Self(Handshake::new(connection, accepted))
    }

    /// Whether the handshake has yet to settle.
    pub fn pending(&self) -> bool {
        self.0.now().is_none()
    }

    /// Waits until the handshake settles.
    pub async fn settled(&self) -> EarlyOutcome {
        self.0.settled().await
    }

    /// Waits until the handshake settles, and fails when the connection failed first.
    pub async fn wait(&self) -> crate::Result<()> {
        self.0.wait().await.map(|_| ())
    }
}
