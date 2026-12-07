//! How `QMux` records travel: with a Size prefix over a byte stream such as TLS (draft-ietf-quic-qmux-02
//! section 4), or one per binary message over WebSocket (draft-lcurley-qmux-websocket).

use std::future::{Future, poll_fn};
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, ready};

use bytes::{Bytes, BytesMut};
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncBufRead, AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;

use super::frame::put_varint;
use crate::varint;

/// Why the next record could not be read.
#[derive(Debug)]
pub enum ReadError {
    /// A record larger than the local `max_record_size`.
    TooLarge { size: u64, max: u64 },
    /// The transport carried something other than records, such as a WebSocket text message.
    Malformed(&'static str),
    /// The transport failed, or ended inside a record.
    Io(io::Error),
}

impl From<io::Error> for ReadError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// The receiving half of a record transport.
pub trait RecordRead: Send + 'static {
    /// The frames of the next record, or `None` once the peer has ended the transport cleanly
    /// between records. A record owns its allocation, no larger than twice the record, so that the
    /// session can account for what its parts keep alive. It must be cancel-safe.
    fn read_record(&mut self) -> impl Future<Output = Result<Option<Bytes>, ReadError>> + Send;
}

/// How much room the session leaves in front of a record's frames, which a transport may use for
/// a header such as the Size prefix: the longest varint.
pub const HEADROOM: usize = varint::MAX_LEN;

/// The sending half of a record transport.
pub trait RecordWrite: Send + 'static {
    /// Sends one record, possibly buffering it until [`RecordWrite::flush`]. Its frames follow the
    /// first [`HEADROOM`] bytes of `record`, which the transport may overwrite.
    fn write_record(
        &mut self,
        record: &mut BytesMut,
    ) -> impl Future<Output = io::Result<()>> + Send;

    /// Sends the buffered records.
    fn flush(&mut self) -> impl Future<Output = io::Result<()>> + Send;

    /// Ends the sending direction gracefully: TLS `close_notify` and a TCP FIN, or the WebSocket
    /// closing handshake.
    fn close_write(&mut self) -> impl Future<Output = io::Result<()>> + Send;
}

/// Small records are gathered and written to the byte stream once this many bytes wait.
const WRITE_BATCH: usize = 64 * 1024;
/// Records at least this large are written on their own, without being copied into the batch.
const DIRECT_WRITE: usize = 16 * 1024;

/// A byte stream shared by the halves of a record transport. Each poll holds the lock only for the
/// call into the stream, which never blocks, as [`tokio::io::split`] does; unlike it, the reading
/// half keeps the stream's own buffer, so a TLS stream's plaintext is read without an extra copy.
struct Shared<T>(Mutex<T>);

impl<T> Shared<T> {
    fn lock(&self) -> MutexGuard<'_, T> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Splits a byte stream, such as a TLS connection, into the halves of a record transport. Records
/// larger than `max_record_size`, which must be the one the session advertises, are refused.
pub fn stream<T>(io: T, max_record_size: u64) -> (StreamReader<T>, StreamWriter<T>)
where
    T: AsyncBufRead + AsyncWrite + Unpin + Send + 'static,
{
    let shared = Arc::new(Shared(Mutex::new(io)));
    (
        StreamReader {
            io: Arc::clone(&shared),
            header: [0; varint::MAX_LEN],
            header_len: 0,
            record: None,
            max_record_size,
            failed: false,
        },
        StreamWriter {
            io: StreamWriteHalf(shared),
            buf: BytesMut::new(),
        },
    )
}

/// The receiving half of a byte stream carrying Size-prefixed records.
pub struct StreamReader<T> {
    io: Arc<Shared<T>>,
    /// The Size prefix of the next record, as far as it has arrived.
    header: [u8; varint::MAX_LEN],
    header_len: usize,
    /// The record being read, into an allocation of its own, and its size.
    record: Option<(BytesMut, usize)>,
    max_record_size: u64,
    /// Set after a record that was too large, after which the stream is only drained.
    failed: bool,
}

impl<T: AsyncBufRead + Unpin> StreamReader<T> {
    fn poll_record(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Bytes>, ReadError>> {
        let shared = Arc::clone(&self.io);
        loop {
            let mut io = shared.lock();
            let available = ready!(Pin::new(&mut *io).poll_fill_buf(cx))?;
            if available.is_empty() {
                if self.failed || (self.header_len == 0 && self.record.is_none()) {
                    return Poll::Ready(Ok(None));
                }
                return Poll::Ready(Err(io::Error::from(io::ErrorKind::UnexpectedEof).into()));
            }
            let taken = if self.failed {
                // Drain the stream, so that closing it does not reset the connection under the
                // CONNECTION_CLOSE on its way to the peer.
                available.len()
            } else if let Some((record, size)) = &mut self.record {
                let n = size.saturating_sub(record.len()).min(available.len());
                record.extend_from_slice(available.get(..n).unwrap_or_default());
                n
            } else {
                self.take_header(available)?
            };
            Pin::new(&mut *io).consume(taken);
            drop(io);
            if let Some(record) = self.take_record() {
                return Poll::Ready(Ok(Some(record)));
            }
        }
    }

    /// Takes what it needs of the Size prefix from `available`, starting the record once all of it
    /// is there, and returns how many bytes it took.
    fn take_header(&mut self, available: &[u8]) -> Result<usize, ReadError> {
        let first = self
            .header
            .first()
            .copied()
            .filter(|_| self.header_len > 0)
            .or_else(|| available.first().copied())
            .unwrap_or_default();
        let len = varint::len_from_first_byte(first);
        let n = len.saturating_sub(self.header_len).min(available.len());
        if let (Some(to), Some(from)) = (
            self.header
                .get_mut(self.header_len..self.header_len.saturating_add(n)),
            available.get(..n),
        ) {
            to.copy_from_slice(from);
        }
        self.header_len = self.header_len.saturating_add(n);
        if self.header_len < len {
            return Ok(n);
        }
        let size =
            varint::decode(self.header.get(..len).unwrap_or_default()).map_or(0, |(size, _)| size);
        self.header_len = 0;
        if size > self.max_record_size {
            self.failed = true;
            return Err(ReadError::TooLarge {
                size,
                max: self.max_record_size,
            });
        }
        // At most max_record_size, which the caller keeps far below usize::MAX.
        let size = usize::try_from(size).unwrap_or(usize::MAX);
        self.record = Some((BytesMut::with_capacity(size), size));
        Ok(n)
    }

    /// The record being read, if all of it has arrived.
    fn take_record(&mut self) -> Option<Bytes> {
        if self
            .record
            .as_ref()
            .is_some_and(|(record, size)| record.len() >= *size)
        {
            return self.record.take().map(|(record, _)| record.freeze());
        }
        None
    }
}

impl<T: AsyncBufRead + AsyncWrite + Unpin + Send + 'static> RecordRead for StreamReader<T> {
    async fn read_record(&mut self) -> Result<Option<Bytes>, ReadError> {
        poll_fn(|cx| self.poll_record(cx)).await
    }
}

/// The byte stream as the writing half sees it.
pub struct StreamWriteHalf<T>(Arc<Shared<T>>);

impl<T: AsyncWrite + Unpin> AsyncWrite for StreamWriteHalf<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.0.lock()).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0.lock()).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0.lock()).poll_shutdown(cx)
    }
}

/// The sending half of a byte stream carrying Size-prefixed records.
pub struct StreamWriter<T> {
    io: StreamWriteHalf<T>,
    /// Small records waiting to be written together.
    buf: BytesMut,
}

impl<T: AsyncWrite + Unpin + Send + 'static> StreamWriter<T> {
    /// The byte stream, for tests that write malformed records.
    #[cfg(test)]
    pub(super) const fn raw(&mut self) -> &mut StreamWriteHalf<T> {
        &mut self.io
    }

    async fn write_buffered(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            self.io.write_all(&self.buf).await?;
            self.buf.clear();
        }
        Ok(())
    }
}

/// Writes the Size prefix of the record that follows `HEADROOM` bytes of `record` into the end of
/// that room, and returns where the prefixed record starts.
fn prefix_size(record: &mut BytesMut) -> usize {
    let len = record.len().saturating_sub(HEADROOM);
    let mut header = BytesMut::with_capacity(varint::MAX_LEN);
    put_varint(&mut header, u64::try_from(len).unwrap_or(u64::MAX));
    let start = HEADROOM.saturating_sub(header.len());
    if let Some(room) = record.get_mut(start..HEADROOM) {
        room.copy_from_slice(&header);
    }
    start
}

impl<T: AsyncWrite + Unpin + Send + 'static> RecordWrite for StreamWriter<T> {
    async fn write_record(&mut self, record: &mut BytesMut) -> io::Result<()> {
        let start = prefix_size(record);
        let prefixed = record.get(start..).unwrap_or_default();
        if prefixed.len() >= DIRECT_WRITE {
            // Large records go out as they are, after the small ones queued before them.
            self.write_buffered().await?;
            return self.io.write_all(prefixed).await;
        }
        self.buf.extend_from_slice(prefixed);
        if self.buf.len() >= WRITE_BATCH {
            self.write_buffered().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.write_buffered().await?;
        self.io.flush().await
    }

    async fn close_write(&mut self) -> io::Result<()> {
        self.write_buffered().await?;
        // TLS sends close_notify, then shuts the TCP connection down for writing.
        self.io.shutdown().await
    }
}

/// Splits a WebSocket connection into the halves of a record transport, one record per binary
/// message. Messages larger than `max_record_size`, which must be the one the session advertises,
/// are refused.
pub fn websocket<S>(
    socket: WebSocketStream<S>,
    max_record_size: u64,
) -> (WebSocketReader<S>, WebSocketWriter<S>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (sink, stream) = socket.split();
    (
        WebSocketReader {
            stream,
            max_record_size,
        },
        WebSocketWriter { sink },
    )
}

type WebSocketSink<S> = futures_util::stream::SplitSink<WebSocketStream<S>, Message>;
type WebSocketSource<S> = futures_util::stream::SplitStream<WebSocketStream<S>>;

/// The receiving half of a WebSocket connection carrying records.
pub struct WebSocketReader<S> {
    stream: WebSocketSource<S>,
    max_record_size: u64,
}

/// `message` in an allocation of its own, no larger than twice it: tungstenite may cut messages
/// out of a buffer they share, and those are copied.
fn owned(message: Bytes) -> Bytes {
    match message.try_into_mut() {
        Ok(owned) if owned.capacity() <= owned.len().saturating_mul(2) => owned.freeze(),
        Ok(oversized) => Bytes::copy_from_slice(&oversized),
        Err(shared) => Bytes::copy_from_slice(&shared),
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> RecordRead for WebSocketReader<S> {
    async fn read_record(&mut self) -> Result<Option<Bytes>, ReadError> {
        loop {
            match self.stream.next().await {
                None | Some(Ok(Message::Close(_))) => return Ok(None),
                Some(Ok(Message::Binary(record))) => {
                    let size = u64::try_from(record.len()).unwrap_or(u64::MAX);
                    if size > self.max_record_size {
                        return Err(ReadError::TooLarge {
                            size,
                            max: self.max_record_size,
                        });
                    }
                    return Ok(Some(owned(record)));
                }
                Some(Ok(Message::Text(_))) => {
                    return Err(ReadError::Malformed("WebSocket text message"));
                }
                // tungstenite answers pings itself.
                Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => {}
                Some(Err(error)) => return Err(ReadError::Io(io::Error::other(error))),
            }
        }
    }
}

/// The sending half of a WebSocket connection carrying records.
pub struct WebSocketWriter<S> {
    sink: WebSocketSink<S>,
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> RecordWrite for WebSocketWriter<S> {
    async fn write_record(&mut self, record: &mut BytesMut) -> io::Result<()> {
        let frames = record.get(HEADROOM..).unwrap_or_default();
        self.sink
            .feed(Message::Binary(Bytes::copy_from_slice(frames)))
            .await
            .map_err(io::Error::other)
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.sink.flush().await.map_err(io::Error::other)
    }

    async fn close_write(&mut self) -> io::Result<()> {
        self.sink.close().await.map_err(io::Error::other)
    }
}

/// A byte stream that has no buffer of its own, such as a pipe in tests, with one in front of its
/// reading side, so that it can carry records.
pub type Buffered<T> = tokio::io::BufReader<T>;

/// `frames` with [`HEADROOM`] in front, as [`RecordWrite::write_record`] takes them.
#[cfg(test)]
pub(super) fn with_headroom(frames: &[u8]) -> BytesMut {
    let mut record = BytesMut::with_capacity(HEADROOM.saturating_add(frames.len()));
    record.resize(HEADROOM, 0);
    record.extend_from_slice(frames);
    record
}

#[cfg(test)]
mod tests {
    use bytes::BufMut;
    use tokio::io::{AsyncWriteExt, DuplexStream};

    use super::*;
    use crate::qmux::frame::tests::vector;

    fn pipe(size: usize) -> (DuplexStream, Buffered<DuplexStream>) {
        let (client, server) = tokio::io::duplex(size);
        (client, Buffered::new(server))
    }

    #[tokio::test]
    async fn records_match_the_golden_vectors() {
        let (client, server) = tokio::io::duplex(1024);
        let (_, mut writer) = stream(Buffered::new(client), 1024);
        let (mut reader, _) = stream(Buffered::new(server), 1024);
        let message = vector("message.stream_and_max_data");
        writer
            .write_record(&mut with_headroom(&message))
            .await
            .expect("write");
        writer.flush().await.expect("flush");
        let record = reader.read_record().await.expect("read").expect("a record");
        assert_eq!(record.to_vec(), message);
        assert_eq!(writer.buf.len(), 0);

        let mut prefixed = with_headroom(&message);
        let start = prefix_size(&mut prefixed);
        assert_eq!(
            prefixed.get(start..).expect("in range"),
            vector("record.stream_and_max_data")
        );

        let mut encoded = BytesMut::new();
        put_varint(&mut encoded, u64::try_from(message.len()).expect("small"));
        encoded.put_slice(&message);
        assert_eq!(encoded.to_vec(), vector("record.stream_and_max_data"));
    }

    #[tokio::test]
    async fn records_split_across_reads_are_reassembled() {
        let (mut client, server) = pipe(1024);
        let (mut reader, _) = stream(server, 1024);
        let read = tokio::spawn(async move {
            let first = reader.read_record().await.expect("read").expect("first");
            let second = reader.read_record().await.expect("read").expect("second");
            let end = reader.read_record().await.expect("clean end");
            (first, second, end)
        });
        // A two-byte Size prefix split across writes, then a record split across writes.
        client.write_all(&[0x40]).await.expect("write");
        client.flush().await.expect("flush");
        tokio::task::yield_now().await;
        client.write_all(&[0x03, b'a']).await.expect("write");
        client.write_all(&[b'b', b'c', 0x00]).await.expect("write");
        client.shutdown().await.expect("shutdown");
        let (first, second, end) = read.await.expect("join");
        assert_eq!(&first[..], b"abc");
        assert!(second.is_empty());
        assert!(end.is_none());
    }

    #[tokio::test]
    async fn records_own_their_allocation() {
        let (mut client, server) = pipe(256 * 1024);
        let (mut reader, _) = stream(server, 64 * 1024);
        let mut bytes = BytesMut::new();
        for (len, fill) in [(3, 1), (40_000, 2), (2, 3)] {
            put_varint(&mut bytes, u64::try_from(len).expect("small"));
            bytes.extend_from_slice(&vec![fill; len]);
        }
        // Delivered in pieces, so that records start and end inside reads.
        for piece in bytes.chunks(7_000) {
            client.write_all(piece).await.expect("write");
        }
        let small = reader.read_record().await.expect("read").expect("small");
        let large = reader.read_record().await.expect("read").expect("large");
        let last = reader.read_record().await.expect("read").expect("last");
        assert_eq!(&small[..], &[1; 3]);
        assert_eq!(&last[..], &[3; 2]);
        assert_eq!(large.len(), 40_000);
        assert!(large.iter().all(|byte| *byte == 2));
        for record in [small, large, last] {
            assert!(record.try_into_mut().is_ok(), "the only owner");
        }
    }

    #[tokio::test]
    async fn large_records_are_written_without_the_batch() {
        let (client, server) = tokio::io::duplex(256 * 1024);
        let (_, mut writer) = stream(Buffered::new(client), 64 * 1024);
        let (mut reader, _) = stream(Buffered::new(server), 64 * 1024);
        writer
            .write_record(&mut with_headroom(b"small"))
            .await
            .expect("small");
        assert_eq!(writer.buf.len(), 6, "a small record waits in the batch");
        let large = vec![9; DIRECT_WRITE];
        writer
            .write_record(&mut with_headroom(&large))
            .await
            .expect("large");
        assert!(writer.buf.is_empty(), "written with the batch before it");
        writer.flush().await.expect("flush");
        assert_eq!(
            &reader.read_record().await.expect("read").expect("small")[..],
            b"small"
        );
        assert_eq!(
            reader.read_record().await.expect("read").expect("large"),
            large
        );
    }

    #[tokio::test]
    async fn a_record_too_large_is_refused() {
        let (mut client, server) = pipe(1024);
        let (mut reader, _) = stream(server, 16);
        client.write_all(&[0x11]).await.expect("write");
        let error = reader.read_record().await.expect_err("too large");
        assert!(matches!(error, ReadError::TooLarge { size: 17, max: 16 }));
    }

    #[tokio::test]
    async fn an_end_inside_a_record_is_an_error() {
        let (mut client, server) = pipe(1024);
        let (mut reader, _) = stream(server, 1024);
        client.write_all(&[0x05, b'a']).await.expect("write");
        client.shutdown().await.expect("shutdown");
        let error = reader.read_record().await.expect_err("truncated");
        assert!(
            matches!(error, ReadError::Io(error) if error.kind() == io::ErrorKind::UnexpectedEof)
        );
    }

    #[test]
    fn shared_messages_are_copied_into_their_own_allocation() {
        let buffer = Bytes::from(vec![1; 100]);
        let message = buffer.slice(10..20);
        let copied = owned(message);
        assert!(copied.try_into_mut().is_ok());
        drop(buffer);
    }
}
