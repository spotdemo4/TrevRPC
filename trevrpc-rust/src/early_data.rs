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

use tokio::sync::watch;

use crate::{Error, Status};

/// The message of the `Unavailable` status of a stream that the server's rejection of 0-RTT
/// discarded, which the server never saw.
pub const EARLY_DATA_REJECTED: &str = "transport unavailable: 0-RTT rejected";

/// Whether `error` failed a stream that the server's rejection of 0-RTT discarded.
pub fn rejected_early(error: &Error) -> bool {
    let status = error.status();
    status.code() == crate::Code::Unavailable && status.message() == EARLY_DATA_REJECTED
}

/// The handshake of a server connection that may carry 0-RTT early data: the calls of routes that
/// do not take early data wait for it.
#[derive(Clone, Debug)]
pub struct HandshakeGate(watch::Receiver<bool>);

impl HandshakeGate {
    /// Watches the handshake of `connection`, a 0.5-RTT connection, which `handshake` resolves.
    pub fn new(connection: &quinn::Connection, handshake: quinn::ZeroRttAccepted) -> Self {
        let (completed, gate) = watch::channel(false);
        let connection = connection.clone();
        tokio::spawn(async move {
            // On a server, the future resolves to whether the client sent 0-RTT data that the
            // server accepted, not to true as quinn documents, and to false when the connection
            // fails first, which leaves the gate closed for good.
            handshake.await;
            if connection.close_reason().is_none() {
                let _ = completed.send(true);
            }
        });
        Self(gate)
    }

    /// Whether the handshake has completed, without waiting.
    pub fn is_completed(&self) -> bool {
        *self.0.borrow()
    }

    /// Waits until the handshake completes, and fails when the connection failed first.
    pub async fn completed(&mut self) -> crate::Result<()> {
        self.0.wait_for(|completed| *completed).await.map_or_else(
            |_| {
                Err(Error::from(Status::unavailable(
                    "transport unavailable: the QUIC handshake failed",
                )))
            },
            |_| Ok(()),
        )
    }
}

/// How the handshake of a client connection that sent 0-RTT early data settled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EarlyOutcome {
    /// The handshake is still running.
    Pending,
    /// The server accepted the early data.
    Accepted,
    /// The server rejected it: the streams opened before are gone, and it never saw them.
    Rejected,
    /// The connection failed first.
    Failed,
}

/// The handshake of a client connection that holds 0-RTT keys. Calls that may not go early wait
/// for it to settle; so do the early calls that failed, to learn whether the server rejected 0-RTT.
#[derive(Clone, Debug)]
pub struct EarlyHandshake(watch::Receiver<EarlyOutcome>);

impl EarlyHandshake {
    /// Watches the handshake of `connection`, which `accepted` resolves.
    pub fn new(connection: &quinn::Connection, accepted: quinn::ZeroRttAccepted) -> Self {
        let (settled, outcome) = watch::channel(EarlyOutcome::Pending);
        let connection = connection.clone();
        tokio::spawn(async move {
            let accepted = accepted.await;
            // It resolves to false when the connection failed first, as for a rejection.
            let failed = connection.close_reason().is_some();
            let _ = settled.send(match (accepted, failed) {
                (true, _) => EarlyOutcome::Accepted,
                (false, false) => EarlyOutcome::Rejected,
                (false, true) => EarlyOutcome::Failed,
            });
        });
        Self(outcome)
    }

    /// Whether the handshake has yet to settle.
    pub fn pending(&self) -> bool {
        *self.0.borrow() == EarlyOutcome::Pending
    }

    /// Waits until the handshake settles.
    pub async fn settled(&self) -> EarlyOutcome {
        let mut outcome = self.0.clone();
        outcome
            .wait_for(|outcome| *outcome != EarlyOutcome::Pending)
            .await
            .map_or(EarlyOutcome::Failed, |outcome| *outcome)
    }

    /// Waits until the handshake settles, and fails when the connection failed first.
    pub async fn wait(&self) -> crate::Result<()> {
        if self.settled().await == EarlyOutcome::Failed {
            return Err(Error::from(Status::unavailable(
                "transport unavailable: the QUIC handshake failed",
            )));
        }
        Ok(())
    }
}
