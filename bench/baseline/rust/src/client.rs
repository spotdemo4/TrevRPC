//! The Echo calls the scenario workers make, over tonic or over connect-rust, each on one HTTP/2
//! connection with TLS that every worker shares, with the library's defaults except where
//! `README.md` says otherwise.

use std::sync::Arc;
use std::time::Duration;

use connectrpc::CompressionRegistry;
use connectrpc::client::{
    BidiStream, ClientConfig, ClientTransport, Http2Connection, ServerStream, SharedHttp2Connection,
};
use hyper_util::rt::TokioIo;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_rustls::TlsConnector;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;
use tonic::codec::CompressionEncoding;
use tonic::metadata::{AsciiMetadataValue, MetadataValue};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};

use crate::BoxError;
use crate::bench::{Config, Moments};
use crate::payload::Payload;
use crate::proto::{connect, grpc};
use crate::server::every_message;
use crate::wire::{CountingStream, WireCounter};

/// How long connecting, the TCP and TLS handshakes and HTTP/2's preface, may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// The request metadata key of `--metadata-size`.
pub const PAD_KEY: &str = "bench-pad";
/// How many requests of a client stream may wait in its channel for the library to take them, as
/// grpc-go's Send returns once a message is buffered for the transport. One stream's requests are
/// fed from its worker's task, so that the connection's task does not generate them.
const STREAM_BUFFER: usize = 16;
/// How many requests may wait at once for connect-rust's shared connection to take them, the
/// bound its documentation suggests for one connection (`Http2Connection::shared`).
const SHARED_BOUND: usize = 1024;

type ConnectTransport = SharedHttp2Connection;
type ConnectBody = <ConnectTransport as ClientTransport>::ResponseBody;

/// One connection, which every worker's clone of the client shares. Each worker keeps its clone
/// for the whole run, so the variants' sizes do not matter.
#[derive(Clone)]
#[allow(clippy::large_enum_variant)]
pub enum Client {
    Grpc {
        client: grpc::echo_client::EchoClient<Channel>,
        pad: Option<AsciiMetadataValue>,
    },
    Connect(connect::EchoClient<ConnectTransport>),
}

/// Connects over `config.transport` and returns the client and the connection's wire counter.
/// Connecting is never part of a measurement, and a failure says it could not connect, which
/// `run.py` runs a cell again on.
pub async fn dial(config: &Config) -> Result<(Client, Arc<WireCounter>), BoxError> {
    let ca = std::fs::read(&config.ca)?;
    let counter = Arc::new(WireCounter::default());
    // gRPC metadata values must be printable ASCII, so the pad is made of 'x'.
    let pad = (config.metadata_size > 0).then(|| "x".repeat(config.metadata_size));
    let client = if config.transport == "connect" {
        dial_connect(config, &ca, Arc::clone(&counter), pad).await?
    } else {
        dial_grpc(config, &ca, Arc::clone(&counter), pad).await?
    };
    Ok((client, counter))
}

fn could_not_connect(addr: &str, err: &(dyn std::error::Error + 'static)) -> BoxError {
    format!("could not connect to {addr}: {}", crate::error_chain(err)).into()
}

/// A tonic `Channel`, which multiplexes every call over one HTTP/2 connection with tonic's defaults
/// (h2's 64 KiB initial windows, no adaptive window). tonic adds TLS, with its own configuration,
/// over the counting TCP connection.
async fn dial_grpc(
    config: &Config,
    ca: &[u8],
    counter: Arc<WireCounter>,
    pad: Option<String>,
) -> Result<Client, BoxError> {
    let tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(ca))
        .domain_name(config.server_name.clone());
    let endpoint = Endpoint::from_shared(format!("https://{}", config.addr))?
        .connect_timeout(CONNECT_TIMEOUT)
        .tls_config(tls)?;
    let addr = config.addr.clone();
    let connector = tower::service_fn(move |_| {
        let (addr, counter) = (addr.clone(), Arc::clone(&counter));
        async move {
            CountingStream::connect(&addr, counter)
                .await
                .map(TokioIo::new)
        }
    });
    let channel = tokio::time::timeout(CONNECT_TIMEOUT, endpoint.connect_with_connector(connector))
        .await
        .map_err(|err| could_not_connect(&config.addr, &err))?
        .map_err(|err| could_not_connect(&config.addr, &err))?;
    let mut client = grpc::echo_client::EchoClient::new(channel);
    if let Some(encoding) = grpc_encoding(&config.compression) {
        client = client.send_compressed(encoding).accept_compressed(encoding);
    }
    let pad = pad
        .map(|pad| MetadataValue::try_from(pad.as_str()))
        .transpose()?;
    Ok(Client::Grpc { client, pad })
}

/// The tonic encoding of a compression mode, which compresses every request and asks the server
/// to compress its responses with it; none asks for nothing.
fn grpc_encoding(compression: &str) -> Option<CompressionEncoding> {
    match compression {
        "gzip" => Some(CompressionEncoding::Gzip),
        "zstd" => Some(CompressionEncoding::Zstd),
        _ => None,
    }
}

/// A connect-rust client of the Connect protocol, with its binary protobuf codec, over one
/// `Http2Connection` shared by every worker: the transport its documentation recommends for a
/// client that knows it speaks HTTP/2, and the one that keeps to one connection. A connector of
/// our own makes the TLS connection, with rustls' defaults and ALPN h2 as connect-rust's own TLS
/// connector does, over the counting TCP connection.
async fn dial_connect(
    config: &Config,
    ca: &[u8],
    counter: Arc<WireCounter>,
    pad: Option<String>,
) -> Result<Client, BoxError> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(ca) {
        roots.add(cert?)?;
    }
    let mut tls = rustls::ClientConfig::builder_with_provider(crate::crypto_provider())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"h2".to_vec()];
    let tls = TlsConnector::from(Arc::new(tls));
    let server_name = ServerName::try_from(config.server_name.clone())?;
    let addr = config.addr.clone();
    let connector = tower::service_fn(move |_| {
        let (addr, counter, tls, server_name) = (
            addr.clone(),
            Arc::clone(&counter),
            tls.clone(),
            server_name.clone(),
        );
        async move {
            let tcp = CountingStream::connect(&addr, counter).await?;
            let stream = tls.connect(server_name, tcp).await?;
            if stream.get_ref().1.alpn_protocol() != Some(b"h2") {
                return Err(std::io::Error::other("the server did not negotiate h2"));
            }
            Ok(TokioIo::new(stream))
        }
    });
    let uri: http::Uri = format!("https://{}", config.addr).parse()?;
    let connection = Http2Connection::builder()
        .establishment_timeout(CONNECT_TIMEOUT)
        .connect_with_connector(connector, uri.clone())
        .await
        .map_err(|err| could_not_connect(&config.addr, &err))?
        .shared(SHARED_BOUND);

    // Only the mode's encoding is registered, so that the server compresses responses only when a
    // mode asks: with connect-rust's default registry, the client would accept gzip and zstd and
    // the server compress every response of 1 KiB or more.
    let mut client_config = ClientConfig::new(uri);
    client_config = match config.compression.as_str() {
        "gzip" => client_config
            .with_compression(
                CompressionRegistry::new().register(connectrpc::compression::GzipProvider::new()),
            )
            .compress_requests("gzip")
            .with_compression_policy(every_message()),
        "zstd" => client_config
            .with_compression(
                CompressionRegistry::new().register(connectrpc::compression::ZstdProvider::new()),
            )
            .compress_requests("zstd")
            .with_compression_policy(every_message()),
        _ => client_config.with_compression(CompressionRegistry::new()),
    };
    if let Some(pad) = pad {
        client_config = client_config.with_default_header(PAD_KEY, pad);
    }
    Ok(Client::Connect(connect::EchoClient::new(
        connection,
        client_config,
    )))
}

/// A response's message length and index.
pub struct Echo {
    pub len: usize,
    pub index: u32,
}

impl Client {
    fn grpc_request<T>(pad: Option<&AsciiMetadataValue>, message: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(message);
        if let Some(pad) = pad {
            request.metadata_mut().insert(PAD_KEY, pad.clone());
        }
        request
    }

    pub async fn unary(&self, message: String) -> Result<Echo, BoxError> {
        match self {
            Self::Grpc { client, pad } => {
                let request = grpc::EchoRequest {
                    message,
                    ..Default::default()
                };
                let response = client
                    .clone()
                    .unary(Self::grpc_request(pad.as_ref(), request))
                    .await?
                    .into_inner();
                Ok(Echo {
                    len: response.message.len(),
                    index: response.index,
                })
            }
            Self::Connect(client) => {
                let response = client
                    .unary(connect::EchoRequest {
                        message,
                        ..Default::default()
                    })
                    .await?;
                let view = response.view();
                Ok(Echo {
                    len: view.message.len(),
                    index: view.index,
                })
            }
        }
    }

    pub async fn server_stream(&self, message: String, count: u32) -> Result<Responses, BoxError> {
        match self {
            Self::Grpc { client, pad } => {
                let request = grpc::EchoRequest {
                    message,
                    count,
                    ..Default::default()
                };
                let responses = client
                    .clone()
                    .server_stream(Self::grpc_request(pad.as_ref(), request))
                    .await?
                    .into_inner();
                Ok(Responses::Grpc(responses))
            }
            Self::Connect(client) => {
                let responses = client
                    .server_stream(connect::EchoRequest {
                        message,
                        count,
                        ..Default::default()
                    })
                    .await?;
                Ok(Responses::Connect(responses))
            }
        }
    }

    /// Sends `messages` requests from `payload` on one call, noting in `moments` when each was
    /// handed to the library, and returns the response with the bytes sent.
    pub async fn client_stream(
        &self,
        messages: usize,
        payload: &mut Payload,
        moments: &mut Moments,
    ) -> Result<(Echo, usize), BoxError> {
        match self {
            Self::Grpc { client, pad } => {
                let (tx, rx) = mpsc::channel(STREAM_BUFFER);
                let request = Self::grpc_request(pad.as_ref(), ReceiverStream::new(rx));
                let mut client = client.clone();
                let call = async move { client.client_stream(request).await };
                let make = |message| grpc::EchoRequest {
                    message,
                    ..Default::default()
                };
                let (sent, response) =
                    tokio::join!(feed(tx, messages, payload, moments, make), call);
                let response = response?.into_inner();
                let echo = Echo {
                    len: response.message.len(),
                    index: response.index,
                };
                Ok((echo, sent))
            }
            Self::Connect(client) => {
                let (tx, rx) = mpsc::channel(STREAM_BUFFER);
                let call = client.client_stream(ReceiverStream::new(rx));
                let make = |message| connect::EchoRequest {
                    message,
                    ..Default::default()
                };
                let (sent, response) =
                    tokio::join!(feed(tx, messages, payload, moments, make), call);
                let response = response?;
                let view = response.view();
                let echo = Echo {
                    len: view.message.len(),
                    index: view.index,
                };
                Ok((echo, sent))
            }
        }
    }

    /// Opens a `Bidi` call, which the worker keeps open for the whole run.
    pub async fn bidi(&self) -> Result<Bidi, BoxError> {
        match self {
            Self::Grpc { client, pad } => {
                let (tx, rx) = mpsc::channel(STREAM_BUFFER);
                let request = Self::grpc_request(pad.as_ref(), ReceiverStream::new(rx));
                // tonic's call returns once the response headers arrive, which a server may send
                // only with its first echo, as grpc-go does: the call runs on a task of its own,
                // which sends the request headers now, and the first round trip waits for it.
                let mut client = client.clone();
                let call = tokio::spawn(async move { client.bidi(request).await });
                Ok(Bidi::Grpc {
                    tx: Some(tx),
                    responses: GrpcResponses::Opening(call),
                })
            }
            Self::Connect(client) => Ok(Bidi::Connect(Box::new(client.bidi().await?))),
        }
    }
}

/// Sends `messages` requests made by `make` from `payload` into `tx`, noting each in `moments`,
/// and returns their message bytes. It stops early if the call ended, whose status then says why.
async fn feed<T>(
    tx: mpsc::Sender<T>,
    messages: usize,
    payload: &mut Payload,
    moments: &mut Moments,
    make: impl Fn(String) -> T,
) -> usize {
    let mut sent = 0;
    for _ in 0..messages {
        let message = payload.next();
        sent += message.len();
        if tx.send(make(message)).await.is_err() {
            break;
        }
        moments.moved();
    }
    sent
}

/// A server stream's responses, which live on their worker's stack for one call.
#[allow(clippy::large_enum_variant)]
pub enum Responses {
    Grpc(tonic::Streaming<grpc::EchoResponse>),
    Connect(ServerStream<ConnectBody, connect::EchoResponseView<'static>>),
}

impl Responses {
    /// The next response, or `None` once the call ended with OK.
    pub async fn next(&mut self) -> Result<Option<Echo>, BoxError> {
        match self {
            Self::Grpc(responses) => Ok(responses.message().await?.map(|response| Echo {
                len: response.message.len(),
                index: response.index,
            })),
            Self::Connect(responses) => Ok(responses
                .message::<connect::EchoResponse>()
                .await?
                .map(|response| Echo {
                    len: response.message().len(),
                    index: response.index(),
                })),
        }
    }
}

/// An open `Bidi` call. Dropping it ends the call.
pub enum Bidi {
    Grpc {
        // None once the requests have ended.
        tx: Option<mpsc::Sender<grpc::EchoRequest>>,
        responses: GrpcResponses,
    },
    Connect(Box<BidiStream<ConnectBody, connect::EchoRequest, connect::EchoResponseView<'static>>>),
}

impl Bidi {
    /// Sends one request and waits for its echo.
    pub async fn round_trip(&mut self, message: String) -> Result<Echo, BoxError> {
        match self {
            Self::Grpc { tx, responses } => {
                let request = grpc::EchoRequest {
                    message,
                    ..Default::default()
                };
                let sent = match tx {
                    Some(tx) => tx.send(request).await.is_ok(),
                    None => false,
                };
                let responses = responses.open().await?;
                if !sent {
                    // The call has ended; its status says why.
                    responses.message().await?;
                    return Err("the bidi call ended".into());
                }
                let response = responses
                    .message()
                    .await?
                    .ok_or("the bidi call ended before its echo")?;
                Ok(Echo {
                    len: response.message.len(),
                    index: response.index,
                })
            }
            Self::Connect(call) => {
                call.send(connect::EchoRequest {
                    message,
                    ..Default::default()
                })
                .await?;
                let response = call
                    .message::<connect::EchoResponse>()
                    .await?
                    .ok_or("the bidi call ended before its echo")?;
                Ok(Echo {
                    len: response.message().len(),
                    index: response.index(),
                })
            }
        }
    }

    /// Ends the requests, as a client that is done does.
    pub fn close(&mut self) {
        match self {
            Self::Grpc { tx, .. } => {
                // Dropping the only sender ends the request stream.
                tx.take();
            }
            Self::Connect(call) => call.close_send(),
        }
    }
}

/// A tonic `Bidi` call's responses: the task of the call until its response headers arrive, then
/// its stream.
pub enum GrpcResponses {
    Opening(JoinHandle<Result<tonic::Response<tonic::Streaming<grpc::EchoResponse>>, Status>>),
    Open(tonic::Streaming<grpc::EchoResponse>),
}

impl GrpcResponses {
    /// The responses, once the call's response headers have arrived.
    async fn open(&mut self) -> Result<&mut tonic::Streaming<grpc::EchoResponse>, BoxError> {
        if let Self::Opening(call) = self {
            *self = Self::Open(call.await??.into_inner());
        }
        match self {
            Self::Open(responses) => Ok(responses),
            Self::Opening(_) => Err("the bidi call did not open".into()),
        }
    }
}
