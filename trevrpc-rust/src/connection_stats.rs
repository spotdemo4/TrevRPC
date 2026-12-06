//! What handlers and channels can learn about their connection; see
//! [`crate::server::RequestContext::connection_stats`] and
//! [`crate::client::Channel::connection_stats`].

use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

use crate::TransportKind;
use crate::sync::MutexExt;

/// A snapshot of what the transport knows about a connection: its round-trip time, congestion
/// window and loss, as this end sees them.
/// [`RequestContext::connection_stats`](crate::server::RequestContext::connection_stats) reads
/// one for the connection a call runs on, and
/// [`Channel::connection_stats`](crate::client::Channel::connection_stats) for a channel's
/// current connection. Every runtime reports the same fields (see the wiki's Connection Stats
/// section).
///
/// Each field is `None` when the transport does not know it:
///
/// - Native QUIC, HTTP/3 and `WebTransport` connections read their QUIC connection's stats from
///   quinn, which has no latest RTT sample or RTT variation.
/// - The TCP fallbacks (`QMux` over TLS, HTTP/2 and `QMux` over `WebSocket`) read the kernel's
///   `TCP_INFO` on Linux, which has no latest RTT sample. Elsewhere, and once their socket has
///   closed, they report only the transport.
///
/// On a server behind a trusted proxy (see [`crate::tcp::TcpFallback::trusted_proxies`]) the
/// stats describe the connection from the proxy, not from the client.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConnectionStats {
    /// The transport of the connection, the same as
    /// [`RequestContext::transport`](crate::server::RequestContext::transport) or
    /// [`Channel::transport`](crate::client::Channel::transport).
    pub transport: Option<TransportKind>,
    /// The smoothed round-trip time (RFC 9002, Section 5.3; on TCP, the kernel's srtt).
    pub smoothed_rtt: Option<Duration>,
    /// The smallest round-trip time seen on the connection's path.
    pub min_rtt: Option<Duration>,
    /// The most recent round-trip time sample.
    pub latest_rtt: Option<Duration>,
    /// The variation of the round-trip time samples (RFC 9002's rttvar; on TCP, the kernel's
    /// rttvar).
    pub rtt_variation: Option<Duration>,
    /// This end's congestion window toward the peer, in bytes: how much it may have in flight.
    pub congestion_window: Option<u64>,
    /// The bytes this end has sent on the connection, retransmissions included: QUIC packet
    /// bytes without UDP and IP headers, or TCP payload bytes.
    pub bytes_sent: Option<u64>,
    /// The packets this end has sent on the connection, lost ones included: QUIC packets, or
    /// TCP segments.
    pub packets_sent: Option<u64>,
    /// The bytes sent that were declared lost. On TCP, the bytes retransmitted, which also
    /// counts spurious retransmissions.
    pub bytes_lost: Option<u64>,
    /// The packets sent that were declared lost. On TCP, the segments retransmitted, which also
    /// counts spurious retransmissions.
    pub packets_lost: Option<u64>,
}

impl ConnectionStats {
    /// Reads a snapshot of the stats of a connection over `transport` from `source`, or of only
    /// the transport without one.
    pub(crate) fn read(transport: Option<TransportKind>, source: Option<&StatsSource>) -> Self {
        let mut stats = Self {
            transport,
            ..Self::default()
        };
        if let Some(source) = source {
            source.read(&mut stats);
        }
        stats
    }
}

/// Where the stats of a connection come from.
#[derive(Clone, Debug)]
pub(crate) enum StatsSource {
    /// The QUIC connection that native QUIC, HTTP/3 and `WebTransport` calls share.
    Quic(quinn::Connection),
    /// The TCP socket under a TCP fallback's TLS, on either end.
    Tcp(TcpStats),
}

impl StatsSource {
    /// Reads the connection's stats into `stats`.
    pub(crate) fn read(&self, stats: &mut ConnectionStats) {
        match self {
            Self::Quic(connection) => read_quic(connection, stats),
            Self::Tcp(tcp) => tcp.read(stats),
        }
    }
}

fn read_quic(connection: &quinn::Connection, stats: &mut ConnectionStats) {
    let quic = connection.stats();
    stats.smoothed_rtt = Some(quic.path.rtt);
    stats.min_rtt = Some(quic.path.min_rtt);
    stats.congestion_window = Some(quic.path.cwnd);
    stats.bytes_sent = Some(quic.udp_tx.bytes);
    stats.packets_sent = Some(quic.path.sent_packets);
    stats.bytes_lost = Some(quic.path.lost_bytes);
    stats.packets_lost = Some(quic.path.lost_packets);
}

/// The file descriptor of a TCP socket while it is open, shared by the socket's
/// [`StatsStream`] and the [`TcpStats`] of the calls on it. The stream clears it under the lock
/// before the socket closes, and readers hold the lock while they use it, so a reader never
/// reads a descriptor the kernel has reused for something else.
#[derive(Debug, Default)]
struct SocketSlot {
    fd: Mutex<Option<i32>>,
}

/// Reads the stats of a TCP connection from its `TCP_INFO`.
#[derive(Clone, Debug)]
pub(crate) struct TcpStats(Arc<SocketSlot>);

impl TcpStats {
    fn read(&self, stats: &mut ConnectionStats) {
        // Held while the socket is read, so that it cannot close meanwhile.
        let guard = self.0.fd.lock_unpoisoned();
        if let Some(fd) = *guard {
            tcp_info::read(fd, stats);
        }
    }
}

/// A TCP stream whose stats [`TcpStats`] reads for as long as the stream is open.
pub(crate) struct StatsStream {
    inner: TcpStream,
    slot: Arc<SocketSlot>,
}

impl StatsStream {
    /// Wraps `stream`, returning it and the source of its stats.
    pub(crate) fn new(stream: TcpStream) -> (Self, StatsSource) {
        let slot = Arc::new(SocketSlot {
            fd: Mutex::new(tcp_info::fd(&stream)),
        });
        let stats = StatsSource::Tcp(TcpStats(Arc::clone(&slot)));
        (
            Self {
                inner: stream,
                slot,
            },
            stats,
        )
    }
}

impl Drop for StatsStream {
    fn drop(&mut self) {
        // Runs before `inner` closes the socket.
        *self.slot.fd.lock_unpoisoned() = None;
    }
}

impl AsyncRead for StatsStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for StatsStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(target_os = "linux")]
mod tcp_info {
    use std::os::fd::AsRawFd;
    use std::time::Duration;

    use tokio::net::TcpStream;

    use super::ConnectionStats;

    /// The length of `struct tcp_info` up to `tcpi_bytes_retrans`, the last field read (Linux
    /// 4.19). An older kernel fills in less, which the length it returns tells.
    const LEN: usize = 216;

    // `Option` for the platforms without `TCP_INFO`, whose `fd` returns `None`.
    #[allow(clippy::unnecessary_wraps)]
    pub(super) fn fd(stream: &TcpStream) -> Option<i32> {
        Some(stream.as_raw_fd())
    }

    /// Reads the `TCP_INFO` of the socket `fd`, returning the buffer and how much of it the
    /// kernel filled in.
    #[allow(unsafe_code)]
    fn getsockopt(fd: i32) -> Option<([u8; LEN], usize)> {
        let mut info = [0_u8; LEN];
        let mut len = libc::socklen_t::try_from(LEN).ok()?;
        // SAFETY: `info` is valid for writes of `len` bytes, and the kernel copies at most `len`
        // bytes into it, byte by byte, and stores the count in `len`. `fd` is the open socket:
        // the caller holds the lock that the socket's stream clears before closing it.
        let result = unsafe {
            libc::getsockopt(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_INFO,
                info.as_mut_ptr().cast(),
                &raw mut len,
            )
        };
        if result != 0 {
            return None;
        }
        Some((info, usize::try_from(len).ok()?.min(LEN)))
    }

    /// Returns the `u32` at `offset` of the first `len` bytes of `info`, or `None` when the
    /// kernel did not fill it in.
    fn u32_at(info: &[u8; LEN], len: usize, offset: usize) -> Option<u32> {
        let bytes = info.get(offset..offset.checked_add(4)?.min(len))?;
        Some(u32::from_ne_bytes(bytes.try_into().ok()?))
    }

    /// Returns the `u64` at `offset`, as [`u32_at`] does.
    fn u64_at(info: &[u8; LEN], len: usize, offset: usize) -> Option<u64> {
        let bytes = info.get(offset..offset.checked_add(8)?.min(len))?;
        Some(u64::from_ne_bytes(bytes.try_into().ok()?))
    }

    // Offsets of the fields read, in `struct tcp_info` of `linux/tcp.h`.
    const SND_MSS: usize = 16;
    const RTT: usize = 68;
    const RTTVAR: usize = 72;
    const SND_CWND: usize = 80;
    const TOTAL_RETRANS: usize = 100;
    const SEGS_OUT: usize = 136;
    const MIN_RTT: usize = 148;
    const BYTES_SENT: usize = 200;
    const BYTES_RETRANS: usize = 208;

    pub(super) fn read(fd: i32, stats: &mut ConnectionStats) {
        let Some((info, len)) = getsockopt(fd) else {
            return;
        };
        let micros = |offset| u32_at(&info, len, offset).map(|us| Duration::from_micros(us.into()));
        stats.smoothed_rtt = micros(RTT);
        stats.rtt_variation = micros(RTTVAR);
        stats.min_rtt = micros(MIN_RTT);
        stats.congestion_window = u32_at(&info, len, SND_CWND)
            .zip(u32_at(&info, len, SND_MSS))
            .map(|(cwnd, mss)| u64::from(cwnd).saturating_mul(mss.into()));
        stats.bytes_sent = u64_at(&info, len, BYTES_SENT);
        stats.packets_sent = u32_at(&info, len, SEGS_OUT).map(u64::from);
        stats.bytes_lost = u64_at(&info, len, BYTES_RETRANS);
        stats.packets_lost = u32_at(&info, len, TOTAL_RETRANS).map(u64::from);
    }
}

#[cfg(not(target_os = "linux"))]
mod tcp_info {
    use tokio::net::TcpStream;

    use super::ConnectionStats;

    /// Only Linux exposes the `TCP_INFO` the stats of a TCP connection come from.
    pub(super) const fn fd(_: &TcpStream) -> Option<i32> {
        None
    }

    pub(super) const fn read(_: i32, _: &mut ConnectionStats) {}
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpListener, TcpStream};

    use super::{ConnectionStats, StatsSource, StatsStream};

    /// Returns the server end of a loopback TCP connection, wrapped, with its stats, after it
    /// sent the client 5 bytes, and the client end.
    async fn loopback() -> (StatsStream, StatsSource, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap());
        let (accepted, client) = tokio::join!(listener.accept(), client);
        let (mut server, stats) = StatsStream::new(accepted.unwrap().0);
        let mut client = client.unwrap();
        server.write_all(b"hello").await.unwrap();
        client.read_exact(&mut [0; 5]).await.unwrap();
        (server, stats, client)
    }

    fn read(stats: &StatsSource) -> ConnectionStats {
        let mut read = ConnectionStats::default();
        stats.read(&mut read);
        read
    }

    #[tokio::test]
    #[cfg_attr(not(target_os = "linux"), ignore = "only Linux reports TCP stats")]
    async fn tcp_stats_last_as_long_as_the_socket() {
        let (server, stats, _client) = loopback().await;
        let open = read(&stats);
        assert!(open.bytes_sent >= Some(5), "{open:?}");
        assert!(open.smoothed_rtt.is_some(), "{open:?}");
        assert!(open.min_rtt.is_some(), "{open:?}");
        assert!(open.rtt_variation.is_some(), "{open:?}");
        assert!(open.congestion_window > Some(0), "{open:?}");
        assert!(open.packets_sent > Some(0), "{open:?}");
        assert_eq!(open.packets_lost, Some(0), "{open:?}");
        assert_eq!(open.bytes_lost, Some(0), "{open:?}");
        assert_eq!(open.latest_rtt, None);

        // A call that outlives its socket reads nothing, rather than another socket that took
        // its descriptor.
        drop(server);
        let _reused = TcpListener::bind("127.0.0.1:0").await.unwrap();
        assert_eq!(read(&stats), ConnectionStats::default());
    }

    #[tokio::test]
    #[cfg_attr(target_os = "linux", ignore = "Linux reports TCP stats")]
    async fn tcp_stats_are_unknown_without_tcp_info() {
        let (_server, stats, _client) = loopback().await;
        assert_eq!(read(&stats), ConnectionStats::default());
    }
}
