//! The errors of `QMux` sessions and streams.

use std::fmt;
use std::io;
use std::sync::Arc;

/// A QUIC transport error code (RFC 9000 section 20.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TransportErrorCode(pub u64);

impl TransportErrorCode {
    pub const NO_ERROR: Self = Self(0x00);
    pub const INTERNAL_ERROR: Self = Self(0x01);
    pub const FLOW_CONTROL_ERROR: Self = Self(0x03);
    pub const STREAM_LIMIT_ERROR: Self = Self(0x04);
    pub const STREAM_STATE_ERROR: Self = Self(0x05);
    pub const FINAL_SIZE_ERROR: Self = Self(0x06);
    pub const FRAME_ENCODING_ERROR: Self = Self(0x07);
    pub const TRANSPORT_PARAMETER_ERROR: Self = Self(0x08);
    pub const PROTOCOL_VIOLATION: Self = Self(0x0a);
}

impl fmt::Display for TransportErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match *self {
            Self::NO_ERROR => "NO_ERROR",
            Self::INTERNAL_ERROR => "INTERNAL_ERROR",
            Self::FLOW_CONTROL_ERROR => "FLOW_CONTROL_ERROR",
            Self::STREAM_LIMIT_ERROR => "STREAM_LIMIT_ERROR",
            Self::STREAM_STATE_ERROR => "STREAM_STATE_ERROR",
            Self::FINAL_SIZE_ERROR => "FINAL_SIZE_ERROR",
            Self::FRAME_ENCODING_ERROR => "FRAME_ENCODING_ERROR",
            Self::TRANSPORT_PARAMETER_ERROR => "TRANSPORT_PARAMETER_ERROR",
            Self::PROTOCOL_VIOLATION => "PROTOCOL_VIOLATION",
            Self(code) => return write!(f, "0x{code:x}"),
        };
        f.write_str(name)
    }
}

/// A `QMux` protocol error: the transport `CONNECTION_CLOSE` an endpoint sends, or received.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransportError {
    pub code: TransportErrorCode,
    /// The type of the frame that caused it, or 0 when it is not known.
    pub frame_type: u64,
    pub reason: String,
}

impl TransportError {
    pub(crate) fn new(
        code: TransportErrorCode,
        frame_type: u64,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            code,
            frame_type,
            reason: reason.into(),
        }
    }
}

/// Why a `QMux` session or stream operation failed.
#[derive(Clone, Debug)]
pub enum Error {
    /// The stream was reset, by the peer (`RESET_STREAM`) when `remote`, and otherwise locally.
    StreamReset { code: u64, remote: bool },
    /// The stream was stopped, by the peer (`STOP_SENDING`) when `remote`, and otherwise locally.
    StreamStopped { code: u64, remote: bool },
    /// Data was written after the stream was finished.
    WriteAfterFinish,
    /// The session was closed by an application, the peer's when `remote`.
    ApplicationClosed {
        code: u64,
        reason: String,
        remote: bool,
    },
    /// The session failed on a protocol error, detected by the peer when `remote`.
    Transport { error: TransportError, remote: bool },
    /// Nothing was sent or received for the negotiated idle timeout.
    IdleTimeout,
    /// The peer's transport parameters did not arrive in time.
    HandshakeTimeout,
    /// The connection under the session failed or ended without a `CONNECTION_CLOSE`.
    ConnectionLost(Option<Arc<io::Error>>),
}

impl Error {
    pub(crate) fn connection_lost(error: io::Error) -> Self {
        Self::ConnectionLost(Some(Arc::new(error)))
    }
}

const fn side(remote: bool) -> &'static str {
    if remote { "remote" } else { "local" }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StreamReset { code, remote } => {
                write!(f, "QMux stream reset by {} with code {code}", side(*remote))
            }
            Self::StreamStopped { code, remote } => {
                write!(
                    f,
                    "QMux stream stopped by {} with code {code}",
                    side(*remote)
                )
            }
            Self::WriteAfterFinish => f.write_str("write on a finished QMux stream"),
            Self::ApplicationClosed {
                code,
                reason,
                remote,
            } => {
                write!(
                    f,
                    "QMux session closed by {} application with code {code}",
                    side(*remote)
                )?;
                if !reason.is_empty() {
                    write!(f, ": {reason}")?;
                }
                Ok(())
            }
            Self::Transport { error, remote } => {
                write!(f, "QMux {} error {}", side(*remote), error.code)?;
                if !error.reason.is_empty() {
                    write!(f, ": {}", error.reason)?;
                }
                Ok(())
            }
            Self::IdleTimeout => f.write_str("QMux session idle timeout"),
            Self::HandshakeTimeout => f.write_str("QMux handshake timed out"),
            Self::ConnectionLost(None) => f.write_str("QMux connection lost"),
            Self::ConnectionLost(Some(error)) => write!(f, "QMux connection lost: {error}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ConnectionLost(Some(error)) => Some(error.as_ref()),
            _ => None,
        }
    }
}
