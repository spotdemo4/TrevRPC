//! Wire bytes: a counter of the bytes a client's TCP connection sends and receives.
//!
//! The counting stream sits directly on the `TcpStream`, below the TLS that tonic, or the
//! connect-rust connector, adds on top of it. So it counts the TLS records of the connection
//! (HTTP/2 frames, TLS record headers and authentication tags, handshake and session tickets), the
//! closest analogue of the UDP payload bytes the QUIC clients report, as the Go baseline counts
//! them: neither includes IP or TCP headers or ACK-only packets.

use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

/// The bytes read and written so far, by every stream that counts into it.
#[derive(Default)]
pub struct WireCounter {
    read: AtomicU64,
    written: AtomicU64,
}

impl WireCounter {
    /// Every byte transferred in either direction so far.
    pub fn total(&self) -> u64 {
        self.read
            .load(Ordering::Relaxed)
            .wrapping_add(self.written.load(Ordering::Relaxed))
    }

    fn add(counter: &AtomicU64, bytes: usize) {
        counter.fetch_add(u64::try_from(bytes).unwrap_or(u64::MAX), Ordering::Relaxed);
    }
}

/// A TCP stream that counts its traffic into a [`WireCounter`].
pub struct CountingStream {
    inner: TcpStream,
    counter: Arc<WireCounter>,
}

impl CountingStream {
    /// Connects to `addr` with `TCP_NODELAY`, as both libraries' own connectors do.
    pub async fn connect(addr: &str, counter: Arc<WireCounter>) -> io::Result<Self> {
        let inner = TcpStream::connect(addr).await?;
        inner.set_nodelay(true)?;
        Ok(Self { inner, counter })
    }
}

impl AsyncRead for CountingStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        ready!(Pin::new(&mut self.inner).poll_read(cx, buf))?;
        WireCounter::add(
            &self.counter.read,
            buf.filled().len().saturating_sub(before),
        );
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for CountingStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = ready!(Pin::new(&mut self.inner).poll_write(cx, buf))?;
        WireCounter::add(&self.counter.written, written);
        Poll::Ready(Ok(written))
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = ready!(Pin::new(&mut self.inner).poll_write_vectored(cx, bufs))?;
        WireCounter::add(&self.counter.written, written);
        Poll::Ready(Ok(written))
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{CountingStream, WireCounter};

    #[tokio::test]
    async fn counts_both_directions() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0; 5];
            stream.read_exact(&mut buf).await.unwrap();
            stream.write_all(b"abc").await.unwrap();
        });
        let counter = Arc::new(WireCounter::default());
        let mut stream = CountingStream::connect(&addr, Arc::clone(&counter))
            .await
            .unwrap();
        stream.write_all(b"hello").await.unwrap();
        let mut buf = [0; 3];
        stream.read_exact(&mut buf).await.unwrap();
        server.await.unwrap();
        assert_eq!(counter.total(), 8);
    }
}
