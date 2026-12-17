//! Server side of `QMux` over WebSocket (draft-lcurley-qmux-websocket) on the TCP listener (ALPN
//! `http/1.1`): the browser fallback for networks or browsers without `WebTransport`.

use std::net::SocketAddr;
use std::sync::Arc;

use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode, header};
use hyper::body::Incoming;
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};

use crate::connection_stats::StatsSource;
use crate::fallback::{ResponseBody, empty_response};
use crate::http_admission::{admission_headers, validate_webtransport_admission};
use crate::qmux_conn::{MAX_RECORD_SIZE, QmuxConnection, server_config};
use crate::serve::unless_shutting_down;
use crate::server::Server;
use crate::{TransportKind, native};

/// The [`crate::QMUX_ALPN`] identifier as a WebSocket subprotocol.
const SUBPROTOCOL: &str = "qmux-02.trevrpc-1";

/// Returns whether `request` asks to upgrade the connection to a WebSocket (RFC 6455 section 4.1).
pub fn is_upgrade(request: &Request<Incoming>) -> bool {
    request.method() == Method::GET
        && header_has_token(request.headers(), &header::CONNECTION, "upgrade")
        && header_has_token(request.headers(), &header::UPGRADE, "websocket")
}

fn header_has_token(headers: &HeaderMap, name: &header::HeaderName, token: &str) -> bool {
    headers
        .get_all(name)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|value| value.trim().eq_ignore_ascii_case(token))
}

/// Answers a WebSocket upgrade request. An admitted upgrade is answered with 101 and handed to
/// `upgrades`, to run once hyper releases the connection; any other is answered with its
/// rejection. Both are logged at debug level.
pub fn accept(
    server: &Server,
    request: Request<Incoming>,
    remote_addr: SocketAddr,
    upgrades: &mpsc::Sender<OnUpgrade>,
) -> Response<ResponseBody> {
    let response = upgrade_response(server, request, remote_addr, upgrades);
    let status = response.status();
    if status == StatusCode::SWITCHING_PROTOCOLS {
        tracing::debug!(%remote_addr, "WebSocket upgrade accepted");
    } else {
        tracing::debug!(%remote_addr, %status, "WebSocket upgrade rejected");
    }
    response
}

/// The response to a WebSocket upgrade request: `101 Switching Protocols`, with the upgrade
/// queued on `upgrades`, or the status that rejects it.
fn upgrade_response(
    server: &Server,
    mut request: Request<Incoming>,
    remote_addr: SocketAddr,
    upgrades: &mpsc::Sender<OnUpgrade>,
) -> Response<ResponseBody> {
    if let Err(status) = admit(server, &request, remote_addr) {
        return empty_response(status);
    }
    let headers = request.headers();
    let Some(key) = headers.get(header::SEC_WEBSOCKET_KEY) else {
        return empty_response(StatusCode::BAD_REQUEST);
    };
    if headers.get(header::SEC_WEBSOCKET_VERSION) != Some(&HeaderValue::from_static("13")) {
        let mut response = empty_response(StatusCode::UPGRADE_REQUIRED);
        response.headers_mut().insert(
            header::SEC_WEBSOCKET_VERSION,
            HeaderValue::from_static("13"),
        );
        return response;
    }
    let Ok(accept_key) = HeaderValue::try_from(derive_accept_key(key.as_bytes())) else {
        return empty_response(StatusCode::BAD_REQUEST);
    };
    // The connection carries at most one upgrade: hyper serves no request after it.
    if upgrades.try_send(hyper::upgrade::on(&mut request)).is_err() {
        return empty_response(StatusCode::CONFLICT);
    }
    let mut response = empty_response(StatusCode::SWITCHING_PROTOCOLS);
    let headers = response.headers_mut();
    headers.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
    headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    headers.insert(header::SEC_WEBSOCKET_ACCEPT, accept_key);
    headers.insert(
        header::SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_static(SUBPROTOCOL),
    );
    response
}

/// Admits a WebSocket upgrade like a `WebTransport` session: same path, same admission policy.
fn admit(
    server: &Server,
    request: &Request<Incoming>,
    remote_addr: SocketAddr,
) -> Result<(), StatusCode> {
    let headers = request.headers();
    if !header_has_token(headers, &header::SEC_WEBSOCKET_PROTOCOL, SUBPROTOCOL) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let authority = headers
        .get(header::HOST)
        .and_then(|host| host.to_str().ok());
    let origin = headers
        .get(header::ORIGIN)
        .and_then(|origin| origin.to_str().ok());
    validate_webtransport_admission(
        server,
        remote_addr,
        request.uri().path(),
        authority,
        origin,
        true,
        &admission_headers(headers),
    )
    .map_or(Ok(()), Err)
}

/// Serves the `QMux` session of an upgraded WebSocket connection from the client at
/// `remote_addr`, whose stats come from `stats`, until it ends.
pub async fn serve_session(
    server: Server,
    upgrade: OnUpgrade,
    remote_addr: SocketAddr,
    stats: StatsSource,
    request_limit: Option<Arc<Semaphore>>,
    shutdown: watch::Receiver<bool>,
) {
    let upgraded = match upgrade.await {
        Ok(upgraded) => upgraded,
        Err(error) => {
            tracing::debug!(%error, %remote_addr, "WebSocket upgrade failed");
            return;
        }
    };
    let record_size = usize::try_from(MAX_RECORD_SIZE).unwrap_or(usize::MAX);
    let websocket_config = WebSocketConfig::default()
        .max_message_size(Some(record_size))
        .max_frame_size(Some(record_size));
    let websocket = WebSocketStream::from_raw_socket(
        TokioIo::new(upgraded),
        Role::Server,
        Some(websocket_config),
    )
    .await;
    let mut config = server_config(server.options());
    config.handshake_timeout = Some(crate::tcp::HANDSHAKE_TIMEOUT);
    let mut shutdown = shutdown;
    let session =
        crate::qmux::Session::over_websocket(websocket, crate::qmux::Role::Server, config);
    let session = match unless_shutting_down(&mut shutdown, session).await {
        Some(Ok(session)) => session,
        Some(Err(error)) => {
            tracing::debug!(%error, %remote_addr, "QMux over WebSocket handshake failed");
            return;
        }
        None => return,
    };
    native::handle_connection(
        server,
        QmuxConnection::new(
            session,
            Some(remote_addr),
            TransportKind::WebSocket,
            Some(stats),
        ),
        request_limit,
        shutdown,
        None,
    )
    .await;
}
