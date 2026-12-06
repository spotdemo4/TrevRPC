//! A test-only `WebTransport` client, on the client session of h3-webtransport, the same stack as
//! the server's `WebTransport` path.

use std::fmt;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;
use h3::quic::{BidiStream as _, RecvStream as _, SendStream as _};
use h3_webtransport::client::Connected;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode, Uri};
use quinn::crypto::rustls::QuicClientConfig;
use quinn::rustls::pki_types::CertificateDer;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

pub use h3_webtransport::client::{CloseInfo, SessionError};

use super::TestResult;

type H3Session = h3_webtransport::client::WebTransportSession<h3_quinn::Connection, Bytes>;
type H3Send = h3_webtransport::stream::SendStream<h3_quinn::SendStream<Bytes>, Bytes>;
type H3Recv = h3_webtransport::stream::RecvStream<h3_quinn::RecvStream, Bytes>;

/// The HTTP/3 error code that `WebTransport` maps its application error code 0 to.
const FIRST_ERROR_CODE: u64 = 0x52e4_a40f_a8db;

/// The error code of a stream reset or `STOP_SENDING` for the `WebTransport` application error
/// `code`, which `WebTransport` maps into a range of HTTP/3 error codes, skipping every 0x1f-th
/// one (draft-ietf-webtrans-http3, section 4.4).
pub fn http3_error_code(code: u32) -> u64 {
    let code = u64::from(code);
    FIRST_ERROR_CODE
        .saturating_add(code)
        .saturating_add(code / 0x1e)
}

/// The `WebTransport` application error code of the HTTP/3 error code `code`, or `None` if `code`
/// is not one `WebTransport` maps a code to: outside its range, or one of the reserved code points
/// it skips.
pub fn webtransport_error_code(code: u64) -> Option<u32> {
    let offset = code.checked_sub(FIRST_ERROR_CODE)?;
    if offset % 0x1f == 0x1e || code > http3_error_code(u32::MAX) {
        return None;
    }
    u32::try_from(offset.saturating_sub(offset / 0x1f)).ok()
}

/// A client endpoint that trusts one server certificate, for `localhost`.
pub struct Client {
    endpoint: quinn::Endpoint,
}

impl Client {
    pub fn new(cert: &CertificateDer<'static>) -> TestResult<Self> {
        let tls = super::client_tls(cert, &[trevrpc::HTTP3_ALPN])?;
        let mut endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
        endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
            QuicClientConfig::try_from(tls)?,
        )));
        Ok(Self { endpoint })
    }

    /// Connects to the authority of the request's URI over a new connection and establishes a
    /// session.
    pub async fn connect(&self, request: ConnectRequest) -> Result<Session, ConnectError> {
        self.try_connect(request)
            .await
            .map_err(ConnectError::Failed)?
    }

    async fn try_connect(
        &self,
        request: ConnectRequest,
    ) -> TestResult<Result<Session, ConnectError>> {
        let addr: SocketAddr = request
            .uri
            .authority()
            .ok_or("the URI has no authority")?
            .as_str()
            .parse()?;
        let connection = self.endpoint.connect(addr, "localhost")?.await?;
        let (h3, send_request) = h3::client::builder()
            .enable_webtransport(true)
            .enable_datagram(true)
            .build::<_, _, Bytes>(h3_quinn::Connection::new(connection.clone()))
            .await?;

        let mut headers = request.headers;
        if !request.protocols.is_empty() {
            let offered = request
                .protocols
                .iter()
                .map(|protocol| format!("{protocol:?}"))
                .collect::<Vec<_>>()
                .join(", ");
            headers.insert("wt-available-protocols", HeaderValue::from_str(&offered)?);
        }

        Ok(
            match H3Session::connect(h3, send_request, request.uri, headers).await? {
                Connected::Session(session) => Ok(Session {
                    session: Arc::new(session),
                    connection,
                }),
                Connected::Rejected { response, .. } => {
                    Err(ConnectError::Rejected(response.status()))
                }
            },
        )
    }
}

/// The CONNECT request that establishes a session.
pub struct ConnectRequest {
    uri: Uri,
    headers: HeaderMap,
    protocols: Vec<String>,
}

impl ConnectRequest {
    pub fn new(uri: Uri) -> Self {
        Self {
            uri,
            headers: HeaderMap::new(),
            protocols: Vec::new(),
        }
    }

    #[must_use]
    pub fn with_header(mut self, name: HeaderName, value: HeaderValue) -> Self {
        self.headers.insert(name, value);
        self
    }

    /// Offers `protocol` in `wt-available-protocols`.
    #[must_use]
    pub fn with_protocol(mut self, protocol: &str) -> Self {
        self.protocols.push(protocol.to_owned());
        self
    }
}

/// Why a session could not be established.
#[derive(Debug)]
pub enum ConnectError {
    /// The server responded to the CONNECT request with a status other than `2xx`.
    Rejected(StatusCode),
    /// The connection or the request failed, for example because the server does not support
    /// `WebTransport`.
    Failed(Box<dyn std::error::Error + Send + Sync>),
}

impl fmt::Display for ConnectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(status) => write!(f, "the server rejected the session with {status}"),
            Self::Failed(error) => write!(f, "the session could not be established: {error}"),
        }
    }
}

impl std::error::Error for ConnectError {}

/// An established session, shared by its clones. The connection closes when the last clone is
/// dropped.
#[derive(Clone)]
pub struct Session {
    session: Arc<H3Session>,
    connection: quinn::Connection,
}

impl Session {
    /// The QUIC connection of the session.
    pub const fn connection(&self) -> &quinn::Connection {
        &self.connection
    }

    pub async fn open_bi(&self) -> Result<(SendStream, RecvStream), h3::error::StreamError> {
        let (send, recv) = self
            .session
            .open_bi(self.session.session_id())
            .await?
            .split();
        Ok((SendStream(send), RecvStream(recv)))
    }

    pub async fn open_uni(&self) -> Result<SendStream, h3::error::StreamError> {
        Ok(SendStream(
            self.session.open_uni(self.session.session_id()).await?,
        ))
    }

    /// Accepts the next unidirectional stream the server opens.
    pub async fn accept_uni(&self) -> TestResult<RecvStream> {
        let (_, recv) = self
            .session
            .accept_uni()
            .await?
            .ok_or("the connection closed")?;
        Ok(RecvStream(recv))
    }

    /// Closes the session with `code` and `reason`, without waiting for the server.
    pub async fn close(&self, code: u32, reason: &str) -> Result<(), h3::error::StreamError> {
        self.session.close(code, reason).await
    }

    /// Waits for the session to end, and both sides of its CONNECT stream to close.
    pub async fn closed(&self) -> Result<CloseInfo, SessionError> {
        self.session.closed().await
    }

    /// The protocol the server picked in `wt-protocol`, unquoted.
    pub fn protocol(&self) -> Option<String> {
        let value = self.session.response().headers().get("wt-protocol")?;
        let value = value.to_str().ok()?;
        Some(value.trim_matches('"').to_owned())
    }

    pub fn send_datagram(&self, payload: Bytes) -> TestResult {
        Ok(self.session.datagram_sender().send_datagram(payload)?)
    }

    /// Reads the next datagram of the session, without its session prefix.
    pub async fn read_datagram(&self) -> TestResult<Bytes> {
        let mut reader = self.session.datagram_reader();
        loop {
            let datagram = reader.read_datagram().await?;
            if datagram.stream_id() == self.session.session_id().into() {
                return Ok(datagram.into_payload());
            }
        }
    }
}

/// The send side of a session's stream.
pub struct SendStream(H3Send);

impl SendStream {
    pub async fn write_all(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.0.write_all(bytes).await
    }

    /// Ends the stream cleanly.
    pub async fn finish(&mut self) -> Result<(), h3::quic::StreamErrorIncoming> {
        poll_fn(|context| self.0.poll_finish(context)).await
    }

    /// Abandons the stream with the `WebTransport` application error `code`.
    pub fn reset(&mut self, code: u32) {
        self.0.reset(http3_error_code(code));
    }

    /// Waits for the peer to send `STOP_SENDING`, and returns its `WebTransport` application error
    /// code. `None` means the stream finished first, or the peer stopped it with a code outside
    /// `WebTransport`'s range, as dropping the stream does.
    pub async fn stopped(&mut self) -> Result<Option<u32>, h3::quic::StreamErrorIncoming> {
        Ok(self.0.stopped().await?.and_then(webtransport_error_code))
    }
}

/// The receive side of a session's stream.
pub struct RecvStream(H3Recv);

impl RecvStream {
    /// Reads some bytes into `buf`, or returns `None` at the end of the stream.
    pub async fn read(&mut self, buf: &mut [u8]) -> std::io::Result<Option<usize>> {
        match self.0.read(buf).await? {
            0 if !buf.is_empty() => Ok(None),
            read => Ok(Some(read)),
        }
    }

    /// Reads the rest of the stream.
    pub async fn read_all(&mut self) -> std::io::Result<Bytes> {
        let mut bytes = Vec::new();
        self.0.read_to_end(&mut bytes).await?;
        Ok(bytes.into())
    }

    /// Asks the peer to stop sending, with the `WebTransport` application error `code`.
    pub fn stop(&mut self, code: u32) {
        self.0.stop_sending(http3_error_code(code));
    }
}

#[test]
fn application_error_codes_map_into_the_http3_range_and_back() {
    // draft-ietf-webtrans-http3, section 4.4: 0x52e4a40fa8db is code 0, and the code points at
    // offsets 0x1e, 0x3d, ... (every 0x1f-th) are reserved and skipped.
    assert_eq!(http3_error_code(0), FIRST_ERROR_CODE);
    assert_eq!(http3_error_code(1), 0x52e4_a40f_a8dc);
    assert_eq!(http3_error_code(0x1d), FIRST_ERROR_CODE + 0x1d);
    assert_eq!(http3_error_code(0x1e), FIRST_ERROR_CODE + 0x1f);
    assert_eq!(http3_error_code(0x3b), FIRST_ERROR_CODE + 0x3c);
    assert_eq!(http3_error_code(0x3c), FIRST_ERROR_CODE + 0x3e);
    for code in [0, 1, 0x1d, 0x1e, 0x1f, 0x3b, 0x3c, 1000, u32::MAX] {
        assert_eq!(webtransport_error_code(http3_error_code(code)), Some(code));
    }
    // The reserved code points.
    assert_eq!(webtransport_error_code(FIRST_ERROR_CODE + 0x1e), None);
    assert_eq!(webtransport_error_code(FIRST_ERROR_CODE + 0x3d), None);
    // Outside the range.
    assert_eq!(webtransport_error_code(0), None);
    assert_eq!(webtransport_error_code(FIRST_ERROR_CODE - 1), None);
    assert_eq!(
        webtransport_error_code(http3_error_code(u32::MAX) + 1),
        None
    );
}
