//! In-memory byte streams for unit tests.

#![allow(clippy::unused_async_trait_impl)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;

use crate::Result;
use crate::datagram::{DatagramTransport, Unsent};
use crate::framed::{ChunkSource, FrameRead, FrameWrite};

/// A readable stream that serves its bytes in small reads and counts what it served.
pub struct Script {
    data: VecDeque<u8>,
    read_size: usize,
    /// Bytes handed out so far.
    pub served: usize,
}

impl Script {
    /// A stream served in three-byte reads, so frames straddle reads.
    pub fn new(data: Vec<u8>) -> Self {
        Self::with_read_size(data, 3)
    }

    pub fn with_read_size(data: Vec<u8>, read_size: usize) -> Self {
        Self {
            data: data.into(),
            read_size,
            served: 0,
        }
    }
}

impl FrameRead for Script {
    async fn read_frame_bytes(&mut self, bytes: &mut [u8]) -> Result<Option<usize>> {
        if self.data.is_empty() {
            return Ok(None);
        }
        let take = bytes.len().min(self.read_size).min(self.data.len());
        for slot in bytes.iter_mut().take(take) {
            *slot = self.data.pop_front().expect("data was checked");
        }
        self.served = self.served.saturating_add(take);
        Ok(Some(take))
    }
}

/// A writable stream that records each write.
#[derive(Default)]
pub struct Sink(pub Vec<Vec<u8>>);

impl FrameWrite for Sink {
    async fn write_frame_chunks(&mut self, chunks: &mut [Bytes]) -> Result<()> {
        self.0
            .push(chunks.iter().flat_map(|chunk| chunk.to_vec()).collect());
        Ok(())
    }
}

/// A datagram transport that takes a limited number of datagrams, refuses the rest, and receives
/// none. Clones share what it took.
#[derive(Clone)]
pub struct Datagrams {
    max: usize,
    room: Arc<AtomicUsize>,
    sent: Arc<Mutex<Vec<Bytes>>>,
}

impl Datagrams {
    /// A transport that sends datagrams of up to `max` bytes, `room` of them before it refuses.
    pub fn new(max: usize, room: usize) -> Self {
        Self {
            max,
            room: Arc::new(AtomicUsize::new(room)),
            sent: Arc::default(),
        }
    }

    /// The datagrams it took.
    pub fn sent(&self) -> Vec<Bytes> {
        self.sent.lock().expect("sent lock").clone()
    }
}

impl DatagramTransport for Datagrams {
    fn max_size(&self) -> Option<usize> {
        Some(self.max)
    }

    async fn send(&self, datagram: Bytes) -> std::result::Result<(), Unsent> {
        self.room
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |room| {
                room.checked_sub(1)
            })
            .map_err(|_| Unsent)?;
        self.sent.lock().expect("sent lock").push(datagram);
        Ok(())
    }

    async fn recv(&self) -> Option<Bytes> {
        std::future::pending().await
    }
}

/// A [`ChunkSource`] that serves fixed chunks and counts how it was read.
pub struct Chunks {
    queue: VecDeque<Bytes>,
    /// Calls to `next_chunk`.
    pub chunk_reads: usize,
    /// Calls to `read_into`.
    pub direct_reads: usize,
}

impl Chunks {
    pub fn new(chunks: impl IntoIterator<Item = Bytes>) -> Self {
        Self {
            queue: chunks.into_iter().collect(),
            chunk_reads: 0,
            direct_reads: 0,
        }
    }
}

impl ChunkSource for Chunks {
    async fn next_chunk(&mut self) -> Result<Option<Bytes>> {
        self.chunk_reads = self.chunk_reads.saturating_add(1);
        Ok(self.queue.pop_front())
    }

    async fn read_into(&mut self, bytes: &mut [u8]) -> Result<Option<usize>> {
        self.direct_reads = self.direct_reads.saturating_add(1);
        let Some(chunk) = self.queue.front_mut() else {
            return Ok(None);
        };
        let take = bytes.len().min(chunk.len());
        let (head, _) = bytes.split_at_mut(take);
        head.copy_from_slice(&chunk.split_to(take));
        if chunk.is_empty() {
            self.queue.pop_front();
        }
        Ok(Some(take))
    }
}

/// A [`ChunkSource`] that serves fixed chunks, each after a pause on tokio's clock, which a test
/// with paused time advances instead of waiting. `read_into` serves a chunk in as many reads as
/// the reader asks for, pausing only before the first.
pub struct Paced {
    parts: VecDeque<(std::time::Duration, Bytes)>,
    /// The pause before the front chunk is over.
    started: bool,
}

impl Paced {
    /// A source of `parts`, each a pause and then the bytes that follow it.
    pub fn new(parts: impl IntoIterator<Item = (std::time::Duration, Bytes)>) -> Self {
        Self {
            parts: parts.into_iter().collect(),
            started: false,
        }
    }

    /// Cuts `data` at `cuts` into parts that come `pause` after each other, the first at once.
    pub fn split(data: &[u8], pause: std::time::Duration, cuts: &[usize]) -> Self {
        let mut parts = Vec::new();
        let mut start = 0;
        for cut in cuts.iter().copied().chain([data.len()]) {
            let wait = if parts.is_empty() {
                std::time::Duration::ZERO
            } else {
                pause
            };
            parts.push((wait, Bytes::copy_from_slice(&data[start..cut])));
            start = cut;
        }
        Self::new(parts)
    }

    async fn wait(&mut self) {
        if !self.started {
            if let Some((pause, _)) = self.parts.front() {
                tokio::time::sleep(*pause).await;
            }
            self.started = true;
        }
    }
}

impl ChunkSource for Paced {
    async fn next_chunk(&mut self) -> Result<Option<Bytes>> {
        self.wait().await;
        self.started = false;
        Ok(self.parts.pop_front().map(|(_, chunk)| chunk))
    }

    async fn read_into(&mut self, bytes: &mut [u8]) -> Result<Option<usize>> {
        self.wait().await;
        let Some((_, chunk)) = self.parts.front_mut() else {
            return Ok(None);
        };
        let take = bytes.len().min(chunk.len());
        let (head, _) = bytes.split_at_mut(take);
        head.copy_from_slice(&chunk.split_to(take));
        if chunk.is_empty() {
            self.parts.pop_front();
            self.started = false;
        }
        Ok(Some(take))
    }
}

/// A QUIC server endpoint on loopback that offers the ALPN protocols `alpn`, with a self-signed
/// certificate for `localhost` and `127.0.0.1`.
pub fn quic_server(
    alpn: &[&[u8]],
) -> (
    quinn::Endpoint,
    quinn::rustls::pki_types::CertificateDer<'static>,
) {
    use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer};

    let certified =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()])
            .expect("a certificate");
    let key = PrivateKeyDer::Pkcs8(certified.signing_key.serialize_der().into());
    let cert = CertificateDer::from(certified.cert);
    let mut tls = crate::crypto::server_config_builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key)
        .expect("a server certificate");
    tls.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
    let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls).expect("a QUIC config");
    let server = quinn::Endpoint::server(
        quinn::ServerConfig::with_crypto(Arc::new(crypto)),
        std::net::SocketAddr::from(([127, 0, 0, 1], 0)),
    )
    .expect("a server endpoint");
    (server, cert)
}

/// A client and a server QUIC connection to each other on loopback, and the endpoints that keep
/// them open.
pub async fn quic_pair() -> (
    quinn::Endpoint,
    quinn::Endpoint,
    quinn::Connection,
    quinn::Connection,
) {
    let (server, cert) = quic_server(&[]);
    let mut roots = quinn::rustls::RootCertStore::empty();
    roots.add(cert).expect("the certificate is a root");
    let tls = crate::crypto::client_config_builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls).expect("a QUIC config");
    let mut client = quinn::Endpoint::client(std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
        .expect("a client endpoint");
    client.set_default_client_config(quinn::ClientConfig::new(Arc::new(crypto)));
    let addr = server.local_addr().expect("the server's address");
    let accepting = server.clone();
    let accepted = tokio::spawn(async move {
        accepting
            .accept()
            .await
            .expect("a connection")
            .await
            .expect("a handshake")
    });
    let connection = client
        .connect(addr, "localhost")
        .expect("a connection attempt")
        .await
        .expect("a handshake");
    let server_connection = accepted.await.expect("the accept task");
    (client, server, connection, server_connection)
}

/// The server side of a `WebTransport` session over h3-quinn.
pub type ServerSession = h3_webtransport::server::WebTransportSession<h3_quinn::Connection, Bytes>;

/// The client side of a `WebTransport` session over h3-quinn.
pub type ClientSession = h3_webtransport::client::WebTransportSession<h3_quinn::Connection, Bytes>;

/// A `WebTransport` session between an h3-webtransport client and server on loopback, and the
/// endpoints that keep its connection open.
pub async fn webtransport_pair() -> (
    (quinn::Endpoint, quinn::Endpoint),
    ServerSession,
    ClientSession,
) {
    use h3_webtransport::client::Connected;
    use h3_webtransport::server::Accepted;

    let (client, server, connection, server_connection) = quic_pair().await;
    let serving = tokio::spawn(async move {
        let mut builder = h3::server::builder();
        builder
            .enable_extended_connect(true)
            .enable_datagram(true)
            .enable_webtransport(true);
        let mut h3 = builder
            .build(h3_quinn::Connection::new(server_connection))
            .await
            .expect("an HTTP/3 connection");
        let (request, stream) = h3
            .accept()
            .await
            .expect("a CONNECT")
            .expect("a CONNECT")
            .resolve_request()
            .await
            .expect("its headers");
        let Ok(Accepted::Session(session)) =
            ServerSession::accept(request, stream, h3, http::HeaderMap::new()).await
        else {
            panic!("expected a WebTransport session");
        };
        session
    });
    let (h3, send_request) = h3::client::builder()
        .enable_webtransport(true)
        .enable_datagram(true)
        .build::<_, _, Bytes>(h3_quinn::Connection::new(connection))
        .await
        .expect("an HTTP/3 client");
    let uri = http::Uri::from_static("https://localhost/trevrpc");
    let Ok(Connected::Session(client_session)) =
        ClientSession::connect(h3, send_request, uri, http::HeaderMap::new()).await
    else {
        panic!("expected a WebTransport session");
    };
    let server_session = serving.await.expect("the server task");
    ((client, server), server_session, client_session)
}
