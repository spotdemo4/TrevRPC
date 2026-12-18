//! 0-RTT early data: a resumed connection runs the unary and server-streaming calls of methods that
//! take early data before the handshake completes, holds the others until it does, never runs a
//! replayed call of another method, and sends the calls the server rejected again.

use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures_util::StreamExt as _;
use quinn::rustls;
use rustls::client::{
    ClientSessionMemoryCache, ClientSessionStore, Resumption, Tls12ClientSessionValue,
    Tls13ClientSessionValue,
};
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::server::StoresServerSessions;
use tokio::net::UdpSocket;
use tokio::sync::Mutex as AsyncMutex;
use tokio::task::JoinHandle;
use tracing_subscriber::layer::SubscriberExt as _;
use trevrpc::client::{CallOptions, Channel, ChannelConfig};
use trevrpc::server::{RequestContext, RouteOptions, Server, ServerOptions};
use trevrpc::{BoxStream, RpcKind};

use crate::greeter;
use crate::support::{self, Serving, TestResult};

const TEST_TIMEOUT: Duration = Duration::from_secs(10);
const SAFE: &str = "/test.Early/Safe";
const UNSAFE: &str = "/test.Early/Unsafe";
/// A server-streaming method that takes early data, which answers with its request twice.
const WATCH: &str = "/test.Early/Watch";
/// The message of the server's event for a call it holds until the handshake completes.
const HELD: &str = "call held until the handshake completes";

/// The calls a server's routes ran.
#[derive(Default)]
struct Counts {
    safe: AtomicUsize,
    unsafe_: AtomicUsize,
    watch: AtomicUsize,
    /// What `RequestContext::early_data` said for each call, with its method.
    early: Mutex<Vec<(&'static str, bool)>>,
}

impl Counts {
    fn safe(&self) -> usize {
        self.safe.load(Ordering::SeqCst)
    }

    fn unsafe_(&self) -> usize {
        self.unsafe_.load(Ordering::SeqCst)
    }

    fn watch(&self) -> usize {
        self.watch.load(Ordering::SeqCst)
    }

    /// Records whether the handler of `path` saw its call run from early data.
    fn record(&self, path: &'static str, context: &RequestContext) {
        self.early
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((path, context.early_data()));
    }

    /// What the handlers of `path` saw, `false` before `true`.
    fn early(&self, path: &str) -> Vec<bool> {
        let mut flags: Vec<bool> = self
            .early
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(method, _)| *method == path)
            .map(|&(_, early)| early)
            .collect();
        flags.sort_unstable();
        flags
    }
}

/// Counts the calls servers hold until the handshake of their connection completes, from the
/// server's `tracing` events on the test's thread, where the test's runtime runs the servers.
#[derive(Clone, Default)]
struct HeldCalls(Arc<AtomicUsize>);

impl HeldCalls {
    /// Counts the held calls until the guard is dropped.
    fn watch(&self) -> tracing::subscriber::DefaultGuard {
        tracing::subscriber::set_default(tracing_subscriber::registry().with(self.clone()))
    }

    fn count(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for HeldCalls {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        struct IsHeld(bool);
        impl tracing::field::Visit for IsHeld {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
                if field.name() == "message" && format!("{value:?}") == HELD {
                    self.0 = true;
                }
            }
        }
        let mut held = IsHeld(false);
        event.record(&mut held);
        if held.0 {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// Waits until `condition` holds, failing the test with `description` if it does not within
/// [`TEST_TIMEOUT`].
async fn until(description: &str, condition: impl Fn() -> bool) -> TestResult {
    within!(TEST_TIMEOUT, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .map_err(|_| format!("timed out waiting for {description}"))?;
    Ok(())
}

/// A client session store that counts the session tickets it received.
#[derive(Debug)]
struct CountedTickets {
    store: ClientSessionMemoryCache,
    tickets: AtomicUsize,
}

impl ClientSessionStore for CountedTickets {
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
        self.tickets.fetch_add(1, Ordering::SeqCst);
    }

    fn take_tls13_ticket(
        &self,
        server_name: &ServerName<'static>,
    ) -> Option<Tls13ClientSessionValue> {
        self.store.take_tls13_ticket(server_name)
    }
}

/// A server session store that forgets no session, unlike rustls's own, which takes a session out
/// when a client resumes it. Shared by several servers, it lets an attacker's replay resume as
/// the client did.
#[derive(Debug, Default)]
struct ReusableSessions(Mutex<HashMap<Vec<u8>, Vec<u8>>>);

impl StoresServerSessions for ReusableSessions {
    fn put(&self, key: Vec<u8>, value: Vec<u8>) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, value);
        true
    }

    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(key)
            .cloned()
    }

    fn take(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.get(key)
    }

    fn can_cache(&self) -> bool {
        true
    }
}

/// Channels that trust one certificate and share one session cache.
struct Client {
    config: ChannelConfig,
    quic: quinn::ClientConfig,
    sessions: Arc<CountedTickets>,
}

fn client(cert: &CertificateDer<'static>) -> TestResult<Client> {
    let config = ChannelConfig::new().with_early_data(true);
    let sessions = Arc::new(CountedTickets {
        store: ClientSessionMemoryCache::new(4),
        tickets: AtomicUsize::new(0),
    });
    let mut tls = support::client_tls(cert, &[trevrpc::ALPN])?;
    tls.resumption = Resumption::store(Arc::<CountedTickets>::clone(&sessions));
    let quic = config.quic_config(tls)?;
    Ok(Client {
        config,
        quic,
        sessions,
    })
}

async fn connect(addr: SocketAddr, client: &Client) -> TestResult<Channel> {
    let mut endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    endpoint.set_default_client_config(client.quic.clone());
    Ok(within!(
        TEST_TIMEOUT,
        Channel::connect_with_config(endpoint, addr, "localhost", client.config.clone()),
    )??)
}

/// Calls `path` on `channel`, marked for early data when `early`.
async fn call(channel: Channel, path: &'static str, early: bool) -> TestResult {
    let request = greeter::HelloRequest {
        name: path.to_owned(),
    };
    let mut call = trevrpc::client::unary::<_, _, greeter::HelloReply, _>(
        &channel,
        path,
        &request,
        CallOptions::default(),
        trevrpc::codec::Prost,
    );
    if early {
        call = call.early_data();
    }
    let reply = within!(TEST_TIMEOUT, call)??;
    ensure_eq!(reply.message, path);
    Ok(())
}

/// Calls [`WATCH`] on `channel`, marked for early data, and checks that it answers twice.
async fn watch(channel: Channel) -> TestResult {
    let request = greeter::HelloRequest {
        name: WATCH.to_owned(),
    };
    let call = trevrpc::client::server_streaming::<_, _, greeter::HelloReply, _>(
        &channel,
        WATCH,
        &request,
        CallOptions::default(),
        trevrpc::codec::Prost,
    )
    .early_data();
    let replies = within!(TEST_TIMEOUT, async move {
        call.await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<trevrpc::Result<Vec<_>>>()
    })??;
    ensure_eq!(replies.len(), 2);
    for reply in replies {
        ensure_eq!(reply.message, WATCH);
    }
    Ok(())
}

/// Awaits a call spawned on its own task.
async fn joined(call: JoinHandle<TestResult>) -> TestResult {
    within!(TEST_TIMEOUT, call)??
}

/// Connects to `server` once, so that the session cache of `client` holds a session that allows
/// early data.
async fn prime(server: &Serving, client: &Client) -> TestResult {
    let channel = connect(server.udp, client).await?;
    call(channel.clone(), SAFE, true).await?;
    // The session ticket follows the handshake.
    until("a session ticket", || {
        client.sessions.tickets.load(Ordering::SeqCst) > 0
    })
    .await?;
    channel.close();
    Ok(())
}

#[tokio::test]
async fn early_data_runs_only_opted_in_calls_before_the_handshake() -> TestResult {
    let held = HeldCalls::default();
    let _watching = held.watch();
    let (server, counts) = serve(true).await?;
    let client = client(&server.cert)?;
    prime(&server, &client).await?;

    // The relay holds back the packets that complete the client's handshake until the test
    // releases them.
    let relay = Relay::start(server.udp).await?;
    let channel = connect(relay.addr, &client).await?;
    let safe = tokio::spawn(call(channel.clone(), SAFE, true));
    let streaming = tokio::spawn(watch(channel.clone()));
    // A client that marks a call for early data when its method does not take it sends it early,
    // but the server holds it until the handshake completes.
    let lying = tokio::spawn(call(channel.clone(), UNSAFE, true));
    // A call of a method that does not take early data waits for the handshake on the client.
    let honest = tokio::spawn(call(channel.clone(), UNSAFE, false));

    // The early-data calls are served while the handshake is held back.
    joined(safe).await?;
    joined(streaming).await?;
    until("the server holding the call sent early", || {
        held.count() > 0
    })
    .await?;
    ensure!(
        !lying.is_finished() && !honest.is_finished() && counts.unsafe_() == 0,
        "the other method ran before the handshake completed"
    );
    relay.release().await;
    joined(lying).await?;
    joined(honest).await?;

    // Once priming, once early.
    ensure_eq!(counts.safe(), 2);
    ensure_eq!(counts.watch(), 1);
    ensure_eq!(counts.unsafe_(), 2);
    // Only the calls served before the handshake completed ran from early data: not the priming
    // call, and not the calls held until the handshake, whatever the client marked.
    ensure_eq!(counts.early(SAFE), [false, true]);
    ensure_eq!(counts.early(WATCH), [true]);
    ensure_eq!(counts.early(UNSAFE), [false, false]);
    channel.close();
    server.stop(TEST_TIMEOUT).await
}

/// How many first connections [`a_first_connection_runs_no_call_from_early_data`] makes.
const FIRST_CONNECTIONS: usize = 50;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_connection_runs_no_call_from_early_data() -> TestResult {
    let (server, counts) = serve(true).await?;
    for _ in 0..FIRST_CONNECTIONS {
        // A client without a session sends nothing early: its call goes out with the packets
        // that complete its handshake, which the relay holds back so that they arrive together.
        let client = client(&server.cert)?;
        let relay = Relay::start(server.udp).await?;
        let channel = connect(relay.addr, &client).await?;
        let call = tokio::spawn(call(channel.clone(), SAFE, true));
        until("the call held back with the handshake", || {
            relay.holds_1rtt()
        })
        .await?;
        relay.release().await;
        joined(call).await?;
        channel.close();
    }
    // The server read each call with the packets that completed the handshake, never before.
    ensure_eq!(counts.early(SAFE), [false; FIRST_CONNECTIONS]);
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn a_replayed_flight_runs_no_other_call() -> TestResult {
    let held = HeldCalls::default();
    let _watching = held.watch();
    // Two servers that share a session store, as servers behind a load balancer do, which
    // forgets no session, unlike rustls's own: the attacker replays the flight to the second.
    let sessions = Arc::new(ReusableSessions::default());
    let (cert, key) = support::self_signed_key()?;
    let tls = || -> TestResult<rustls::ServerConfig> {
        let mut tls = trevrpc::crypto::server_config_builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert.clone()], key.clone_key())?;
        tls.session_storage = Arc::<ReusableSessions>::clone(&sessions);
        Ok(tls)
    };
    let (server, counts) = serve_tls(true, (cert.clone(), tls()?)).await?;
    let (replica, replayed) = serve_tls(true, (cert.clone(), tls()?)).await?;
    let client = client(&cert)?;
    prime(&server, &client).await?;

    let relay = Relay::start(server.udp).await?;
    let channel = connect(relay.addr, &client).await?;
    let safe = tokio::spawn(call(channel.clone(), SAFE, true));
    let streaming = tokio::spawn(watch(channel.clone()));
    let lying = tokio::spawn(call(channel.clone(), UNSAFE, true));
    joined(safe).await?;
    joined(streaming).await?;
    until("the server holding the call sent early", || {
        held.count() > 0
    })
    .await?;
    relay.release().await;
    joined(lying).await?;
    ensure_eq!(counts.unsafe_(), 1);
    let before = held.count();

    relay.replay(replica.udp).await?;
    until("the replayed early-data calls", || {
        replayed.safe() == 1 && replayed.watch() == 1
    })
    .await?;
    // The replica holds the replayed call of the other method until a handshake that never
    // completes, since the attacker does not hold the keys.
    until("the replica holding the replayed call", || {
        held.count() > before
    })
    .await?;
    ensure_eq!(replayed.unsafe_(), 0);
    // The replayed calls ran from early data, the replica never saw the handshake complete.
    ensure_eq!(replayed.early(SAFE), [true]);
    ensure_eq!(replayed.early(WATCH), [true]);
    channel.close();
    server.stop(TEST_TIMEOUT).await?;
    replica.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn calls_the_server_rejected_are_sent_again() -> TestResult {
    // Two servers with one certificate: the client offers the session of the first to the second,
    // which knows nothing of it and takes no early data.
    let (cert, key) = support::self_signed_key()?;
    let tls = || -> TestResult<rustls::ServerConfig> {
        Ok(trevrpc::crypto::server_config_builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert.clone()], key.clone_key())?)
    };
    let (server, _) = serve_tls(true, (cert.clone(), tls()?)).await?;
    let (refusing, counts) = serve_tls(false, (cert.clone(), tls()?)).await?;
    let client = client(&cert)?;
    prime(&server, &client).await?;

    let channel = connect(refusing.udp, &client).await?;
    let (unary, streaming, other) = tokio::join!(
        futures_util::future::try_join3(
            call(channel.clone(), SAFE, true),
            call(channel.clone(), SAFE, true),
            call(channel.clone(), SAFE, true),
        ),
        futures_util::future::try_join(watch(channel.clone()), watch(channel.clone())),
        call(channel.clone(), UNSAFE, false),
    );
    unary?;
    streaming?;
    other?;
    ensure_eq!(counts.safe(), 3);
    ensure_eq!(counts.watch(), 2);
    ensure_eq!(counts.unsafe_(), 1);
    // The connection serves calls normally afterwards.
    call(channel.clone(), SAFE, true).await?;
    watch(channel.clone()).await?;
    call(channel.clone(), UNSAFE, false).await?;
    // A server that rejects 0-RTT runs no call from early data, the client's resent ones
    // included.
    ensure_eq!(counts.early(SAFE), [false; 4]);
    ensure_eq!(counts.early(WATCH), [false; 3]);
    ensure_eq!(counts.early(UNSAFE), [false; 2]);
    channel.close();
    server.stop(TEST_TIMEOUT).await?;
    refusing.stop(TEST_TIMEOUT).await
}

/// Serves a route that takes early data and one that does not, which count the calls they run.
async fn serve(early_data: bool) -> TestResult<(Serving, Arc<Counts>)> {
    serve_tls(early_data, support::self_signed()?).await
}

/// [`serve`] with a TLS configuration of its own.
async fn serve_tls(
    early_data: bool,
    tls: (CertificateDer<'static>, rustls::ServerConfig),
) -> TestResult<(Serving, Arc<Counts>)> {
    let counts = Arc::new(Counts::default());
    let mut server = Server::new();
    server.set_options(
        ServerOptions::new()
            .with_early_data(early_data)
            .with_graceful_shutdown_timeout(Some(Duration::from_millis(500))),
    );
    let safe = Arc::clone(&counts);
    server.route_with_options(
        SAFE,
        RouteOptions::new().with_early_data(),
        move |context, body| {
            safe.record(SAFE, &context);
            safe.safe.fetch_add(1, Ordering::SeqCst);
            async move { Ok(body.to_vec()) }
        },
    );
    let unsafe_ = Arc::clone(&counts);
    server.route_with_options(UNSAFE, RouteOptions::new(), move |context, body| {
        unsafe_.record(UNSAFE, &context);
        unsafe_.unsafe_.fetch_add(1, Ordering::SeqCst);
        async move { Ok(body.to_vec()) }
    });
    let watch = Arc::clone(&counts);
    server.route_streaming_with_options(
        WATCH,
        RpcKind::ServerStreaming,
        RouteOptions::new().with_early_data(),
        move |context, body, _| {
            watch.record(WATCH, &context);
            watch.watch.fetch_add(1, Ordering::SeqCst);
            let replies: BoxStream<Vec<u8>> = Box::pin(futures_util::stream::iter([
                Ok(body.to_vec()),
                Ok(body.to_vec()),
            ]));
            async move { Ok(replies) }
        },
    );
    Ok((support::serve(server, tls).await?, counts))
}

#[test]
fn early_data_cannot_go_on_routes_whose_requests_stream() {
    for kind in [RpcKind::ClientStreaming, RpcKind::BidirectionalStreaming] {
        let registered = std::panic::catch_unwind(|| {
            Server::new().route_streaming_with_options(
                "/test.Early/Stream",
                kind,
                RouteOptions::new().with_early_data(),
                |_, _, _| async { Err(trevrpc::Error::from(trevrpc::Status::unimplemented(""))) },
            );
        });
        assert!(registered.is_err(), "a {kind:?} route took early data");
    }
}

/// Forwards the datagrams of one QUIC client to a server. It holds back the client's datagrams
/// that carry Handshake or 1-RTT packets, which complete its handshake, until [`Relay::release`],
/// and records the others, its Initial and 0-RTT packets, which an attacker can replay.
struct Relay {
    addr: SocketAddr,
    back: Arc<UdpSocket>,
    early: Arc<Mutex<Vec<Vec<u8>>>>,
    /// The datagrams held back, `None` once released.
    held: Arc<AsyncMutex<Option<Vec<Vec<u8>>>>>,
    tasks: Vec<JoinHandle<()>>,
}

impl Relay {
    async fn start(server: SocketAddr) -> TestResult<Self> {
        let front = Arc::new(UdpSocket::bind("127.0.0.1:0").await?);
        let back = Arc::new(UdpSocket::bind("127.0.0.1:0").await?);
        back.connect(server).await?;
        let addr = front.local_addr()?;
        let client = Arc::new(Mutex::new(None::<SocketAddr>));
        let early = Arc::new(Mutex::new(Vec::new()));
        let held = Arc::new(AsyncMutex::new(Some(Vec::new())));
        let upstream = {
            let (front, back, client, early, held) = (
                Arc::clone(&front),
                Arc::clone(&back),
                Arc::clone(&client),
                Arc::clone(&early),
                Arc::clone(&held),
            );
            tokio::spawn(async move {
                let mut buffer = vec![0; 65536];
                while let Ok((n, from)) = front.recv_from(&mut buffer).await {
                    *client.lock().unwrap_or_else(PoisonError::into_inner) = Some(from);
                    let datagram = buffer.get(..n).unwrap_or_default().to_vec();
                    if advances_handshake(&datagram) {
                        if let Some(held) = held.lock().await.as_mut() {
                            held.push(datagram);
                            continue;
                        }
                    } else {
                        early
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .push(datagram.clone());
                    }
                    let _ = back.send(&datagram).await;
                }
            })
        };
        let downstream = {
            let back = Arc::clone(&back);
            tokio::spawn(async move {
                let mut buffer = vec![0; 65536];
                while let Ok(n) = back.recv(&mut buffer).await {
                    let to = *client.lock().unwrap_or_else(PoisonError::into_inner);
                    if let Some(to) = to {
                        let _ = front.send_to(buffer.get(..n).unwrap_or_default(), to).await;
                    }
                }
            })
        };
        Ok(Self {
            addr,
            back,
            early,
            held,
            tasks: vec![upstream, downstream],
        })
    }

    /// Whether the relay holds back a datagram that carries a 1-RTT packet.
    fn holds_1rtt(&self) -> bool {
        self.held.try_lock().is_ok_and(|held| {
            held.as_ref()
                .is_some_and(|held| held.iter().any(|datagram| carries_1rtt(datagram)))
        })
    }

    /// Forwards the datagrams held back so far, and every later one at once.
    async fn release(&self) {
        let mut held = self.held.lock().await;
        for datagram in held.take().unwrap_or_default() {
            let _ = self.back.send(&datagram).await;
        }
    }

    /// Sends the client's recorded Initial and 0-RTT datagrams to `server` from a socket of its
    /// own, which ignores what the server answers.
    async fn replay(&self, server: SocketAddr) -> TestResult {
        let socket = UdpSocket::bind("127.0.0.1:0").await?;
        socket.connect(server).await?;
        let early = self
            .early
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        ensure!(
            !early.is_empty(),
            "the relay recorded no Initial or 0-RTT datagrams"
        );
        for datagram in early {
            socket.send(&datagram).await?;
        }
        // The socket answers the server's packets with nothing; keep it open meanwhile.
        tokio::spawn(async move {
            let mut buffer = vec![0; 65536];
            while tokio::time::timeout(TEST_TIMEOUT, socket.recv(&mut buffer))
                .await
                .is_ok_and(|received| received.is_ok())
            {}
        });
        Ok(())
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// The kinds of QUIC version 1 packets a client sends.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Packet {
    Initial,
    ZeroRtt,
    Handshake,
    OneRtt,
}

/// Whether a client datagram carries a Handshake or 1-RTT packet: the client's Finished, or what
/// it sends once it has sent it.
fn advances_handshake(datagram: &[u8]) -> bool {
    carries(datagram, |packet| {
        matches!(packet, Packet::Handshake | Packet::OneRtt)
    })
}

/// Whether a client datagram carries a 1-RTT packet.
fn carries_1rtt(datagram: &[u8]) -> bool {
    carries(datagram, |packet| packet == Packet::OneRtt)
}

/// Whether a client datagram carries a packet that `wanted` accepts. It reads the long headers of
/// QUIC version 1 to find coalesced packets; a 1-RTT packet, with a short header, comes last.
fn carries(mut datagram: &[u8], wanted: impl Fn(Packet) -> bool) -> bool {
    while datagram.iter().any(|&byte| byte != 0) {
        let Some(&first) = datagram.first() else {
            return false;
        };
        if first & 0x80 == 0 {
            return wanted(Packet::OneRtt);
        }
        let packet_type = (first >> 4) & 0x3;
        let packet = match packet_type {
            0 => Packet::Initial,
            1 => Packet::ZeroRtt,
            2 => Packet::Handshake,
            // Retry, which only servers send.
            _ => return false,
        };
        if wanted(packet) {
            return true;
        }
        let Some(rest) = skip_long_header(datagram, packet_type) else {
            return false;
        };
        datagram = rest;
    }
    false
}

/// The bytes after the long header packet at the start of `datagram`, of type `packet_type`.
fn skip_long_header(datagram: &[u8], packet_type: u8) -> Option<&[u8]> {
    // The first byte and the version, then the destination and the source connection ID.
    let mut rest = datagram.get(5..)?;
    for _ in 0..2 {
        let (&len, ids) = rest.split_first()?;
        rest = ids.get(usize::from(len)..)?;
    }
    if packet_type == 0 {
        // An Initial packet's token.
        let (len, n) = varint(rest)?;
        rest = rest.get(n.checked_add(len)?..)?;
    }
    let (len, n) = varint(rest)?;
    rest.get(n.checked_add(len)?..)
}

/// Reads a QUIC variable-length integer, and how many bytes it took.
fn varint(bytes: &[u8]) -> Option<(usize, usize)> {
    let (&first, rest) = bytes.split_first()?;
    let len = 1_usize << (first >> 6);
    let mut value = u64::from(first & 0x3f);
    for &byte in rest.get(..len.checked_sub(1)?)? {
        value = (value << 8) | u64::from(byte);
    }
    Some((usize::try_from(value).ok()?, len))
}
