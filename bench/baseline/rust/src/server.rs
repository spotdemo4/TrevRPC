//! `server`: Echo over gRPC with tonic and over the Connect protocol with connect-rust, each over
//! HTTP/2 with TLS on a listener of its own, with each library's defaults. Both decompress gzip and
//! zstd requests and compress each response with an encoding the client accepts, which the bench
//! client sets to its request's.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use connectrpc::{
    CompressionPolicy, CompressionRegistry, ConnectError, ConnectRpcService, ErrorCode,
    RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream,
};
use futures_util::{Stream, StreamExt, stream};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::io::AsyncReadExt;
use tokio::sync::watch;
use tonic::codec::CompressionEncoding;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Identity, ServerTlsConfig};
use tonic::{Code, Status, Streaming};

use crate::BoxError;
use crate::flags::Flags;
use crate::proto::{connect, grpc};

/// The request metadata whose value `Unary` appends to its echo.
const SUFFIX_KEY: &str = "interop-suffix";
/// The Connect server's HTTP/2 receive windows, in place of connect-rust's adaptive window, which
/// starts both at 64 KiB. h2 (0.4.16 and later) closes a connection with `ENHANCE_YOUR_CALM`
/// ("too_many_data_frames") once the DATA frames under 256 bytes that it holds unread cost more
/// than a budget of half the connection window, charging each `256 - length` bytes. A connect-rust
/// client sends every message of a client stream in a DATA frame of its own, 71 bytes for a 64-byte
/// message, so at 64 KiB a budget of 32 KiB lets the server hold only about 177 of them unread,
/// which 64 client streams of 100 messages overrun; at hyper's default of 1 MiB, about 2,800,
/// which they still overran in one run of two. The stream window is hyper's default, as tonic's
/// server has it; the connection window of 16 MiB makes the budget 8 MiB, about 45,000 such
/// frames, more than the server's 200 concurrent streams hold with 100 messages each (20,000).
const CONNECT_STREAM_WINDOW: u32 = 1024 * 1024;
const CONNECT_CONNECTION_WINDOW: u32 = 16 * 1024 * 1024;
/// How long a stop waits for calls in flight before it closes the servers outright.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

pub struct Config {
    cert: String,
    key: String,
    host: String,
    grpc_port: u16,
    connect_port: u16,
}

impl Config {
    pub fn parse(args: &[String]) -> Result<Self, BoxError> {
        let flags = Flags::parse(args, &["cert", "key", "host", "port", "connect-port"])?;
        let config = Self {
            cert: flags.string("cert", ""),
            key: flags.string("key", ""),
            host: flags.string("host", "127.0.0.1"),
            grpc_port: flags.number("port", 0)?,
            connect_port: flags.number("connect-port", 0)?,
        };
        if config.cert.is_empty() || config.key.is_empty() {
            return Err("server needs --cert and --key".into());
        }
        Ok(config)
    }
}

/// Serves both until stdin reaches EOF or a signal arrives. Once both listen it prints exactly one
/// JSON line, `{"grpc":<port>,"connect":<port>}`, to stdout.
pub async fn run(config: &Config) -> Result<(), BoxError> {
    let cert_pem = std::fs::read(&config.cert)?;
    let key_pem = std::fs::read(&config.key)?;

    let grpc_incoming =
        TcpIncoming::bind(format!("{}:{}", config.host, config.grpc_port).parse()?)?
            .with_nodelay(Some(true));
    let grpc_port = grpc_incoming.local_addr()?.port();
    let connect_server =
        connectrpc::Server::bind(format!("{}:{}", config.host, config.connect_port))
            .await?
            .with_tls(Arc::new(connect_tls(&cert_pem, &key_pem)?))
            .with_http2_initial_stream_window_size(CONNECT_STREAM_WINDOW)
            .with_http2_initial_connection_window_size(CONNECT_CONNECTION_WINDOW);
    let connect_port = connect_server.local_addr()?.port();

    let (stop, stopped) = watch::channel(false);
    let signal = move || {
        let mut stopped = stopped.clone();
        async move {
            let _ = stopped.wait_for(|&stop| stop).await;
        }
    };

    let grpc_service = grpc::echo_server::EchoServer::new(GrpcEcho)
        .accept_compressed(CompressionEncoding::Gzip)
        .accept_compressed(CompressionEncoding::Zstd)
        .send_compressed(CompressionEncoding::Gzip)
        .send_compressed(CompressionEncoding::Zstd);
    let mut grpc_task = tokio::spawn(
        tonic::transport::Server::builder()
            .tls_config(ServerTlsConfig::new().identity(Identity::from_pem(&cert_pem, &key_pem)))?
            .add_service(grpc_service)
            .serve_with_incoming_shutdown(grpc_incoming, signal()),
    );
    let connect_service = ConnectRpcService::new(connect::EchoServer::new(ConnectEcho))
        .with_compression(CompressionRegistry::default())
        .with_compression_policy(every_message());
    let mut connect_task =
        tokio::spawn(connect_server.serve_with_service_and_shutdown(connect_service, signal()));

    println!(
        "{}",
        serde_json::json!({ "grpc": grpc_port, "connect": connect_port })
    );

    let mut stdin = tokio::io::stdin();
    let mut sink = Vec::new();
    tokio::select! {
        _ = stdin.read_to_end(&mut sink) => {}
        () = crate::interrupted() => {}
        result = &mut grpc_task => return Err(format!("gRPC server stopped: {:?}", result?).into()),
        result = &mut connect_task => {
            return Err(format!("Connect server stopped: {:?}", result?).into());
        }
    }
    let _ = stop.send(true);
    // Both drain their calls in parallel; past the grace the process exits, closing them.
    let _ = tokio::time::timeout(SHUTDOWN_GRACE, async {
        let _ = tokio::join!(grpc_task, connect_task);
    })
    .await;
    Ok(())
}

/// Compress every message the client accepts compressed, whatever its size, as the compression
/// modes mean and gRPC does; connect-rust's default leaves messages under 1 KiB uncompressed.
pub fn every_message() -> CompressionPolicy {
    CompressionPolicy::default().with_min_size(0)
}

/// rustls' defaults with the certificate, offering HTTP/2 and HTTP/1.1 by ALPN.
fn connect_tls(cert_pem: &[u8], key_pem: &[u8]) -> Result<rustls::ServerConfig, BoxError> {
    let certs = CertificateDer::pem_slice_iter(cert_pem).collect::<Result<Vec<_>, _>>()?;
    let key = PrivateKeyDer::from_pem_slice(key_pem)?;
    let mut tls = rustls::ServerConfig::builder_with_provider(crate::crypto_provider())
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
    tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(tls)
}

/// Echo with tonic, as `interop/README.md` describes it.
struct GrpcEcho;

fn grpc_failure(code: u32, message: &str) -> Status {
    Status::new(Code::from(i32::try_from(code).unwrap_or(i32::MAX)), message)
}

type GrpcStream = Pin<Box<dyn Stream<Item = Result<grpc::EchoResponse, Status>> + Send>>;

#[tonic::async_trait]
impl grpc::echo_server::Echo for GrpcEcho {
    async fn unary(
        &self,
        request: tonic::Request<grpc::EchoRequest>,
    ) -> Result<tonic::Response<grpc::EchoResponse>, Status> {
        let suffix = request
            .metadata()
            .get(SUFFIX_KEY)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let request = request.into_inner();
        if request.fail_code != 0 {
            return Err(grpc_failure(request.fail_code, &request.fail_message));
        }
        let mut message = request.message;
        if let Some(suffix) = suffix {
            message.push_str(&suffix);
        }
        Ok(tonic::Response::new(grpc::EchoResponse {
            message,
            index: 0,
        }))
    }

    async fn client_stream(
        &self,
        request: tonic::Request<Streaming<grpc::EchoRequest>>,
    ) -> Result<tonic::Response<grpc::EchoResponse>, Status> {
        let mut requests = request.into_inner();
        let mut message = String::new();
        let mut count = 0_u32;
        while let Some(request) = requests.message().await? {
            if request.fail_code != 0 {
                return Err(grpc_failure(request.fail_code, &request.fail_message));
            }
            message.push_str(&request.message);
            count = count.wrapping_add(1);
        }
        Ok(tonic::Response::new(grpc::EchoResponse {
            message,
            index: count,
        }))
    }

    type ServerStreamStream = GrpcStream;

    async fn server_stream(
        &self,
        request: tonic::Request<grpc::EchoRequest>,
    ) -> Result<tonic::Response<GrpcStream>, Status> {
        let request = request.into_inner();
        let failure = (request.fail_code != 0)
            .then(|| Err(grpc_failure(request.fail_code, &request.fail_message)));
        let message = request.message;
        let responses = (0..request.count).map(move |index| {
            Ok(grpc::EchoResponse {
                message: message.clone(),
                index,
            })
        });
        Ok(tonic::Response::new(Box::pin(
            stream::iter(responses).chain(stream::iter(failure)),
        )))
    }

    type BidiStream = GrpcStream;

    async fn bidi(
        &self,
        request: tonic::Request<Streaming<grpc::EchoRequest>>,
    ) -> Result<tonic::Response<GrpcStream>, Status> {
        let requests = request.into_inner().map(|item| {
            item.map(|request| Echoed {
                message: request.message,
                count: request.count,
                fail_code: request.fail_code,
                fail_message: request.fail_message,
            })
        });
        let responses = bidi_responses(requests, grpc_failure, |message, index| {
            grpc::EchoResponse { message, index }
        });
        Ok(tonic::Response::new(Box::pin(responses)))
    }
}

/// Echo with connect-rust, as `interop/README.md` describes it.
struct ConnectEcho;

fn connect_failure(code: u32, message: &str) -> ConnectError {
    ConnectError::new(
        ErrorCode::from_grpc_code(code).unwrap_or(ErrorCode::Unknown),
        message,
    )
}

fn connect_response(message: String, index: u32) -> connect::EchoResponse {
    connect::EchoResponse {
        message,
        index,
        ..Default::default()
    }
}

// The handlers name their concrete return types, which the generated trait leaves opaque.
#[allow(refining_impl_trait)]
impl connect::Echo for ConnectEcho {
    async fn unary(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, connect::EchoRequest>,
    ) -> ServiceResult<connect::EchoResponse> {
        let request = request.view();
        if request.fail_code != 0 {
            return Err(connect_failure(request.fail_code, request.fail_message));
        }
        let mut message = request.message.to_owned();
        if let Some(suffix) = ctx.header(SUFFIX_KEY).and_then(|value| value.to_str().ok()) {
            message.push_str(suffix);
        }
        Response::ok(connect_response(message, 0))
    }

    async fn client_stream(
        &self,
        _ctx: RequestContext,
        mut requests: connectrpc::InboundStream<connect::EchoRequest>,
    ) -> ServiceResult<connect::EchoResponse> {
        let mut message = String::new();
        let mut count = 0_u32;
        while let Some(request) = requests.next().await {
            let request = request?;
            if request.fail_code() != 0 {
                return Err(connect_failure(request.fail_code(), request.fail_message()));
            }
            message.push_str(request.message());
            count = count.wrapping_add(1);
        }
        Response::ok(connect_response(message, count))
    }

    async fn server_stream(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, connect::EchoRequest>,
    ) -> ServiceResult<ServiceStream<connect::EchoResponse>> {
        let request = request.view();
        let failure = (request.fail_code != 0)
            .then(|| Err(connect_failure(request.fail_code, request.fail_message)));
        let message = request.message.to_owned();
        let responses =
            (0..request.count).map(move |index| Ok(connect_response(message.clone(), index)));
        Response::stream_ok(stream::iter(responses).chain(stream::iter(failure)))
    }

    async fn bidi(
        &self,
        _ctx: RequestContext,
        requests: connectrpc::InboundStream<connect::EchoRequest>,
    ) -> ServiceResult<ServiceStream<connect::EchoResponse>> {
        let requests = requests.map(|item| {
            item.map(|request| Echoed {
                message: request.message().to_owned(),
                count: request.count(),
                fail_code: request.fail_code(),
                fail_message: request.fail_message().to_owned(),
            })
        });
        Response::stream_ok(bidi_responses(requests, connect_failure, connect_response))
    }
}

/// The fields of a `Bidi` request its responses depend on, whichever library decoded it.
struct Echoed {
    message: String,
    count: u32,
    fail_code: u32,
    fail_message: String,
}

/// `Bidi`'s responses to `requests`: `max(count, 1)` echoes of the `i`th request with index `i`,
/// ending with the status of the first request with a `fail_code`, or with the first error, or
/// with OK at the end of the requests.
fn bidi_responses<E, R>(
    requests: impl Stream<Item = Result<Echoed, E>> + Send + Unpin + 'static,
    failure: fn(u32, &str) -> E,
    response: fn(String, u32) -> R,
) -> impl Stream<Item = Result<R, E>> + Send + 'static
where
    E: Send + 'static,
    R: Send + 'static,
{
    struct State<S> {
        requests: S,
        index: u32,
        // The message still to echo and how many more times.
        pending: Option<(String, u32)>,
        done: bool,
    }
    let state = State {
        requests,
        index: 0,
        pending: None,
        done: false,
    };
    stream::unfold(state, move |mut state| async move {
        loop {
            if state.done {
                return None;
            }
            if let Some((message, remaining)) = state.pending.take() {
                let index = state.index;
                if remaining > 1 {
                    state.pending = Some((message.clone(), remaining - 1));
                } else {
                    state.index = state.index.wrapping_add(1);
                }
                return Some((Ok(response(message, index)), state));
            }
            match state.requests.next().await {
                None => return None,
                Some(Err(err)) => {
                    state.done = true;
                    return Some((Err(err), state));
                }
                Some(Ok(request)) if request.fail_code != 0 => {
                    state.done = true;
                    return Some((
                        Err(failure(request.fail_code, &request.fail_message)),
                        state,
                    ));
                }
                Some(Ok(request)) => state.pending = Some((request.message, request.count.max(1))),
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use futures_util::{StreamExt, stream};

    use super::{Echoed, bidi_responses};

    fn request(message: &str, count: u32, fail_code: u32) -> Result<Echoed, String> {
        Ok(Echoed {
            message: message.to_owned(),
            count,
            fail_code,
            fail_message: "failed".to_owned(),
        })
    }

    #[tokio::test]
    async fn grpc_unary_appends_the_suffix_and_fails_with_the_code() {
        use crate::proto::grpc::{EchoRequest, echo_server::Echo as _};

        let mut request = tonic::Request::new(EchoRequest {
            message: "hi".to_owned(),
            ..Default::default()
        });
        request
            .metadata_mut()
            .insert(super::SUFFIX_KEY, "!".parse().unwrap());
        let response = super::GrpcEcho.unary(request).await.unwrap().into_inner();
        assert_eq!((response.message.as_str(), response.index), ("hi!", 0));

        let failing = tonic::Request::new(EchoRequest {
            fail_code: 8,
            fail_message: "slow down".to_owned(),
            ..Default::default()
        });
        let status = super::GrpcEcho.unary(failing).await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert_eq!(status.message(), "slow down");
    }

    #[tokio::test]
    async fn bidi_echoes_each_request_count_times_and_stops_at_a_failure() {
        let requests = stream::iter(vec![
            request("a", 0, 0),
            request("b", 2, 0),
            request("c", 1, 5),
            request("d", 1, 0),
        ]);
        let responses: Vec<_> = bidi_responses(
            requests,
            |code, message| format!("{code} {message}"),
            |message, index| (message, index),
        )
        .collect()
        .await;
        assert_eq!(
            responses,
            vec![
                Ok(("a".to_owned(), 0)),
                Ok(("b".to_owned(), 1)),
                Ok(("b".to_owned(), 1)),
                Err("5 failed".to_owned()),
            ]
        );
    }
}
