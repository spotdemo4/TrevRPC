//! Session tests: two sessions over an in-memory pipe, and sessions against a raw peer that writes
//! and reads records itself.

use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncWriteExt, DuplexStream};

use super::frame::{self, Frame, Parser, put_varint};
use super::record::{self, Buffered, RecordRead, RecordWrite, StreamReader, StreamWriter};
use super::*;

const WINDOW: u64 = 64 * 1024;
const TIMEOUT: Duration = Duration::from_secs(10);

fn server_config() -> Config {
    Config {
        parameters: Parameters {
            initial_max_data: 4 * WINDOW,
            initial_max_stream_data_bidi_remote: WINDOW,
            initial_max_streams_bidi: 4,
            max_record_size: 64 * 1024,
            ..Parameters::default()
        },
        ..Config::default()
    }
}

fn client_config() -> Config {
    Config {
        parameters: Parameters {
            initial_max_data: 2 * WINDOW,
            initial_max_stream_data_bidi_local: WINDOW,
            max_record_size: 64 * 1024,
            ..Parameters::default()
        },
        ..Config::default()
    }
}

async fn pair(client: Config, server: Config) -> (Session, Session) {
    let (a, b) = tokio::io::duplex(256 * 1024);
    let (client, server) = tokio::join!(
        Session::over_stream(Buffered::new(a), Role::Client, client),
        Session::over_stream(Buffered::new(b), Role::Server, server),
    );
    (
        client.expect("client handshake"),
        server.expect("server handshake"),
    )
}

fn payload(len: usize, seed: usize) -> Bytes {
    (0..len)
        .map(|i| {
            let value = i.wrapping_mul(31).wrapping_add(seed) % 251;
            u8::try_from(value).expect("byte")
        })
        .collect()
}

async fn within<F: std::future::Future>(future: F) -> F::Output {
    tokio::time::timeout(TIMEOUT, future)
        .await
        .expect("timed out")
}

#[tokio::test]
async fn transfers_larger_than_the_windows_round_trip() {
    let (client, server) = pair(client_config(), server_config()).await;
    let request = payload(1 << 20, 1);
    let response = payload(3 << 20, 2);

    let serve = {
        let response = response.clone();
        tokio::spawn(async move {
            let (mut send, mut recv) = server.accept_stream().await.expect("accept");
            let request = recv.read_to_end(usize::MAX).await.expect("request");
            send.write_chunks(&mut [response]).await.expect("response");
            send.finish().expect("finish");
            (request, server)
        })
    };
    let (mut send, mut recv) = within(client.open_stream()).await.expect("open");
    let mut chunks: Vec<Bytes> = request.chunks(10_000).map(Bytes::copy_from_slice).collect();
    within(send.write_chunks(&mut chunks))
        .await
        .expect("request");
    send.finish().expect("finish");
    let received = within(recv.read_to_end(usize::MAX))
        .await
        .expect("response");
    let (request_served, _server) = serve.await.expect("join");
    assert_eq!(request_served, request);
    assert_eq!(received, response);
}

#[tokio::test]
async fn many_streams_share_the_connection() {
    let (client, server) = pair(client_config(), server_config()).await;
    tokio::spawn(async move {
        while let Ok((mut send, mut recv)) = server.accept_stream().await {
            tokio::spawn(async move {
                let request = recv.read_to_end(usize::MAX).await.expect("request");
                send.write_chunks(&mut [request]).await.expect("echo");
                send.finish().expect("finish");
            });
        }
    });
    let calls = (0..32).map(|i| {
        let client = client.clone();
        async move {
            let (mut send, mut recv) = client.open_stream().await.expect("open");
            let request = payload(100_000 + i, i);
            send.write_chunks(&mut [request.clone()])
                .await
                .expect("write");
            send.finish().expect("finish");
            assert_eq!(recv.read_to_end(usize::MAX).await.expect("read"), request);
        }
    });
    within(futures_util::future::join_all(calls)).await;
}

#[tokio::test]
async fn opening_waits_for_the_peer_to_grant_streams() {
    let mut server_config = server_config();
    server_config.parameters.initial_max_streams_bidi = 1;
    let (client, server) = pair(client_config(), server_config).await;
    let (mut send, mut recv) = client.open_stream().await.expect("first stream");
    let second = client.open_stream();
    let mut second = std::pin::pin!(second);
    assert!(
        futures_util::poll!(&mut second).is_pending(),
        "the stream limit is used up"
    );

    send.finish().expect("finish");
    let (mut server_send, mut server_recv) = server.accept_stream().await.expect("accept");
    assert!(server_recv.read_to_end(16).await.expect("read").is_empty());
    server_send.finish().expect("finish");
    assert!(recv.read_to_end(16).await.expect("read").is_empty());
    drop((server_send, server_recv));
    within(second).await.expect("second stream");
}

#[tokio::test]
async fn resets_and_stops_carry_their_codes_both_ways() {
    let (client, server) = pair(client_config(), server_config()).await;

    let (mut send, mut recv) = client.open_stream().await.expect("open");
    send.write_all(b"hello").await.expect("write");
    let (mut server_send, mut server_recv) = within(server.accept_stream()).await.expect("accept");
    send.reset(7);
    let error = within(server_recv.read_to_end(1024))
        .await
        .expect_err("reset");
    assert!(
        matches!(
            error,
            Error::StreamReset {
                code: 7,
                remote: true
            }
        ),
        "{error}"
    );

    server_send.write_all(b"partial").await.expect("write");
    recv.stop(9);
    let code = within(server_send.stopped()).await.expect("stopped");
    assert_eq!(code, 9);
    let error = server_send.write_all(b"more").await.expect_err("stopped");
    assert!(
        matches!(
            error,
            Error::StreamStopped {
                code: 9,
                remote: true
            }
        ),
        "{error}"
    );
}

#[tokio::test]
async fn closed_sees_the_reset_but_leaves_the_data_readable() {
    let (client, server) = pair(client_config(), server_config()).await;
    let (mut send, _recv) = client.open_stream().await.expect("open");
    send.write_all(b"data").await.expect("write");
    send.finish().expect("finish");
    let (_server_send, mut server_recv) = within(server.accept_stream()).await.expect("accept");
    within(server_recv.closed()).await.expect("a clean end");
    assert_eq!(
        server_recv.read_to_end(16).await.expect("read"),
        Bytes::from_static(b"data")
    );
}

#[tokio::test]
async fn dropping_an_unfinished_send_stream_resets_it() {
    let (client, server) = pair(client_config(), server_config()).await;
    let (mut send, recv) = client.open_stream().await.expect("open");
    send.write_all(b"abandoned").await.expect("write");
    drop((send, recv));
    let (_send, mut server_recv) = within(server.accept_stream()).await.expect("accept");
    let error = within(server_recv.read_to_end(1024))
        .await
        .expect_err("reset");
    assert!(
        matches!(
            error,
            Error::StreamReset {
                code: 0,
                remote: true
            }
        ),
        "{error}"
    );
}

#[tokio::test]
async fn closing_reaches_the_peer_with_its_code_and_reason() {
    let (client, server) = pair(client_config(), server_config()).await;
    client.close(42, "bye");
    let error = within(server.closed()).await;
    assert!(
        matches!(&error, Error::ApplicationClosed { code: 42, reason, remote: true } if reason == "bye"),
        "{error}"
    );
    let error = within(client.closed()).await;
    assert!(
        matches!(
            error,
            Error::ApplicationClosed {
                code: 42,
                remote: false,
                ..
            }
        ),
        "{error}"
    );
    assert!(server.accept_stream().await.is_err());
}

#[tokio::test]
async fn sendable_data_written_before_close_is_delivered_first() {
    let (client, server) = pair(client_config(), server_config()).await;
    // Within the server's 64 KiB stream window, so flow control lets all of it go before the
    // CONNECTION_CLOSE. Data that flow control holds back is dropped, as QUIC drops it all.
    let data = payload(50_000, 3);
    let (mut send, _recv) = client.open_stream().await.expect("open");
    send.write_chunks(&mut [data.clone()]).await.expect("write");
    send.finish().expect("finish");
    client.close(0, "done");
    let error = within(server.closed()).await;
    assert!(
        matches!(error, Error::ApplicationClosed { remote: true, .. }),
        "{error}"
    );
    let (_send, mut recv) = server
        .accept_stream()
        .await
        .expect("accepted before the close");
    assert_eq!(recv.read_to_end(usize::MAX).await.expect("read"), data);
}

#[tokio::test]
async fn dropping_every_handle_closes_the_session() {
    let (client, server) = pair(client_config(), server_config()).await;
    drop(client);
    let error = within(server.closed()).await;
    assert!(
        matches!(
            error,
            Error::ApplicationClosed {
                code: 0,
                remote: true,
                ..
            }
        ),
        "{error}"
    );
}

#[tokio::test(start_paused = true)]
async fn an_idle_session_times_out() {
    let mut server_config = server_config();
    server_config.parameters.max_idle_timeout = Duration::from_secs(3);
    let (client, server) = pair(client_config(), server_config).await;
    assert_eq!(client.idle_timeout(), Some(Duration::from_secs(3)));
    let error = within(server.closed()).await;
    assert!(matches!(error, Error::IdleTimeout), "{error}");
    within(client.closed()).await;
}

#[tokio::test(start_paused = true)]
async fn keep_alives_keep_a_quiet_session_open() {
    let mut server_config = server_config();
    server_config.parameters.max_idle_timeout = Duration::from_secs(3);
    server_config.keep_alive = Some(Duration::from_millis(1500));
    let (client, server) = pair(client_config(), server_config).await;
    tokio::time::sleep(Duration::from_secs(30)).await;
    let (mut send, _recv) = client.open_stream().await.expect("still open");
    send.write_all(b"x").await.expect("write");
    send.finish().expect("finish");
    let (_send, mut recv) = within(server.accept_stream()).await.expect("accept");
    assert_eq!(&recv.read_to_end(16).await.expect("read")[..], b"x");
}

#[tokio::test(start_paused = true)]
async fn the_handshake_times_out_without_the_peers_parameters() {
    let (a, _b) = tokio::io::duplex(1024);
    let config = Config {
        handshake_timeout: Some(Duration::from_secs(2)),
        ..client_config()
    };
    let error = Session::over_stream(Buffered::new(a), Role::Client, config)
        .await
        .err()
        .expect("no parameters arrive");
    assert!(matches!(error, Error::HandshakeTimeout), "{error}");
}

// ---------------------------------------------------------------------------------------------
// Against a raw peer
// ---------------------------------------------------------------------------------------------

/// The other end of a session, which writes and reads records itself.
struct RawPeer {
    reader: StreamReader<Buffered<DuplexStream>>,
    writer: StreamWriter<Buffered<DuplexStream>>,
}

impl RawPeer {
    async fn send(&mut self, frames: &[u8]) {
        self.writer
            .write_record(&mut record::with_headroom(frames))
            .await
            .expect("write");
        self.writer.flush().await.expect("flush");
    }

    async fn send_parameters(&mut self, parameters: &Parameters) {
        let mut buf = BytesMut::new();
        parameters.encode(&mut buf);
        self.send(&buf).await;
    }

    /// The frames of the next record, or `None` once the session ended the connection.
    async fn frames(&mut self) -> Option<Vec<Frame>> {
        let record = within(self.reader.read_record()).await.ok()??;
        let mut parser = Parser::new(record);
        let mut frames = Vec::new();
        while parser.has_more() {
            frames.push(parser.next_frame().expect("a valid frame").1);
        }
        Some(frames)
    }

    /// Reads frames until one `matches`.
    async fn until(&mut self, matches: impl Fn(&Frame) -> bool) -> Frame {
        loop {
            let frames = self.frames().await.expect("the connection is open");
            if let Some(frame) = frames.into_iter().find(&matches) {
                return frame;
            }
        }
    }

    /// The transport error code of the `CONNECTION_CLOSE` the session sends.
    async fn transport_close(&mut self) -> TransportErrorCode {
        match self
            .until(|frame| matches!(frame, Frame::ConnectionClose { .. }))
            .await
        {
            Frame::ConnectionClose { code, .. } => TransportErrorCode(code),
            other => panic!("not a CONNECTION_CLOSE: {other:?}"),
        }
    }
}

/// A server session against a raw client that has sent `parameters`.
async fn raw_client(parameters: Parameters) -> (Session, RawPeer) {
    let (a, b) = tokio::io::duplex(256 * 1024);
    let (reader, writer) = record::stream(Buffered::new(a), 64 * 1024);
    let mut peer = RawPeer { reader, writer };
    let server = tokio::spawn(Session::over_stream(
        Buffered::new(b),
        Role::Server,
        server_config(),
    ));
    peer.send_parameters(&parameters).await;
    let session = within(server).await.expect("join").expect("handshake");
    let Some(frames) = peer.frames().await else {
        panic!("the server's parameters");
    };
    assert!(matches!(
        frames.first(),
        Some(Frame::TransportParameters(_))
    ));
    (session, peer)
}

fn raw_parameters() -> Parameters {
    Parameters {
        initial_max_data: 1 << 20,
        initial_max_stream_data_bidi_local: 1 << 20,
        max_record_size: 64 * 1024,
        ..Parameters::default()
    }
}

fn stream_frame(id: u64, offset: u64, data: &[u8], fin: bool) -> Vec<u8> {
    let mut buf = BytesMut::new();
    frame::put_stream_header(&mut buf, id, offset, data.len(), fin);
    buf.extend_from_slice(data);
    buf.to_vec()
}

#[tokio::test]
async fn a_first_frame_other_than_the_parameters_is_a_protocol_violation() {
    let (a, b) = tokio::io::duplex(64 * 1024);
    let (reader, writer) = record::stream(Buffered::new(a), 64 * 1024);
    let mut peer = RawPeer { reader, writer };
    let server = tokio::spawn(Session::over_stream(
        Buffered::new(b),
        Role::Server,
        server_config(),
    ));
    peer.send(&[0x10, 0x01]).await;
    assert_eq!(
        peer.transport_close().await,
        TransportErrorCode::PROTOCOL_VIOLATION
    );
    assert!(within(server).await.expect("join").is_err());
}

#[tokio::test]
async fn a_datagram_is_a_protocol_violation() {
    let (session, mut peer) = raw_client(raw_parameters()).await;
    peer.send(&frame::tests::vector("invalid.protocol_violation.datagram"))
        .await;
    assert_eq!(
        peer.transport_close().await,
        TransportErrorCode::PROTOCOL_VIOLATION
    );
    let error = within(session.closed()).await;
    assert!(
        matches!(&error, Error::Transport { error, remote: false } if error.code == TransportErrorCode::PROTOCOL_VIOLATION),
        "{error}"
    );
}

#[tokio::test]
async fn invalid_frames_close_with_their_error() {
    for (name, bytes) in frame::tests::golden() {
        let Some(rest) = name.strip_prefix("invalid.") else {
            continue;
        };
        let expected = match rest.split('.').next() {
            Some("frame_encoding") => TransportErrorCode::FRAME_ENCODING_ERROR,
            Some("protocol_violation") => TransportErrorCode::PROTOCOL_VIOLATION,
            // Parameters after the first frame are a repetition, so these go first instead.
            Some("transport_parameter") => {
                let (a, b) = tokio::io::duplex(64 * 1024);
                let (reader, writer) = record::stream(Buffered::new(a), 64 * 1024);
                let mut peer = RawPeer { reader, writer };
                let server = tokio::spawn(Session::over_stream(
                    Buffered::new(b),
                    Role::Server,
                    server_config(),
                ));
                peer.send(&bytes).await;
                assert_eq!(
                    peer.transport_close().await,
                    TransportErrorCode::TRANSPORT_PARAMETER_ERROR,
                    "{name}"
                );
                assert!(within(server).await.expect("join").is_err());
                continue;
            }
            other => panic!("unknown error class {other:?}"),
        };
        let (_session, mut peer) = raw_client(raw_parameters()).await;
        peer.send(&bytes).await;
        assert_eq!(peer.transport_close().await, expected, "{name}");
    }
}

#[tokio::test]
async fn data_beyond_the_stream_window_is_a_flow_control_error() {
    let (_session, mut peer) = raw_client(raw_parameters()).await;
    let data = vec![0; usize::try_from(WINDOW).expect("small") + 1];
    // Split across records, which hold at most 64 KiB.
    peer.send(&stream_frame(0, 0, &data[..40_000], false)).await;
    peer.send(&stream_frame(0, 40_000, &data[40_000..], false))
        .await;
    assert_eq!(
        peer.transport_close().await,
        TransportErrorCode::FLOW_CONTROL_ERROR
    );
}

#[tokio::test]
async fn streams_beyond_the_limit_are_a_stream_limit_error() {
    let (_session, mut peer) = raw_client(raw_parameters()).await;
    // The server grants four streams: 0, 4, 8 and 12.
    peer.send(&stream_frame(16, 0, b"x", true)).await;
    assert_eq!(
        peer.transport_close().await,
        TransportErrorCode::STREAM_LIMIT_ERROR
    );
}

#[tokio::test]
async fn unidirectional_streams_are_refused() {
    let (_session, mut peer) = raw_client(raw_parameters()).await;
    peer.send(&stream_frame(2, 0, b"x", true)).await;
    assert_eq!(
        peer.transport_close().await,
        TransportErrorCode::STREAM_LIMIT_ERROR
    );
}

#[tokio::test]
async fn a_completed_stream_grants_another() {
    let (session, mut peer) = raw_client(raw_parameters()).await;
    peer.send(&stream_frame(0, 0, b"hi", true)).await;
    let (mut send, mut recv) = within(session.accept_stream()).await.expect("accept");
    assert_eq!(&recv.read_to_end(16).await.expect("read")[..], b"hi");
    send.finish().expect("finish");
    let frame = peer
        .until(|frame| matches!(frame, Frame::MaxStreams { .. }))
        .await;
    assert_eq!(frame, Frame::MaxStreams { bidi: true, max: 5 });
}

#[tokio::test]
async fn reading_returns_credit_to_the_peer() {
    let (session, mut peer) = raw_client(raw_parameters()).await;
    let data = vec![7; 40_000];
    peer.send(&stream_frame(0, 0, &data, false)).await;
    let (_send, mut recv) = within(session.accept_stream()).await.expect("accept");
    let mut read = 0;
    while read < data.len() {
        read += recv.read_chunk().await.expect("read").expect("data").len();
    }
    // Past half the 64 KiB stream window: the window slides to the bytes read.
    let frame = peer
        .until(|frame| matches!(frame, Frame::MaxStreamData { .. }))
        .await;
    assert_eq!(
        frame,
        Frame::MaxStreamData {
            id: 0,
            max: 40_000 + WINDOW
        }
    );
}

#[tokio::test]
async fn pings_are_answered() {
    let (_session, mut peer) = raw_client(raw_parameters()).await;
    let mut buf = BytesMut::new();
    frame::put_ping(&mut buf, frame::PING, 0);
    peer.send(&buf).await;
    let frame = peer
        .until(|frame| matches!(frame, Frame::PingResponse(_)))
        .await;
    assert_eq!(frame, Frame::PingResponse(0));

    // The sequence must increase.
    peer.send(&buf).await;
    assert_eq!(
        peer.transport_close().await,
        TransportErrorCode::PROTOCOL_VIOLATION
    );
}

#[tokio::test]
async fn higher_priorities_send_first() {
    let (session, mut peer) = raw_client(raw_parameters()).await;
    for id in [0, 4] {
        peer.send(&stream_frame(id, 0, b"", true)).await;
    }
    let (mut low, _low_recv) = within(session.accept_stream()).await.expect("accept");
    let (mut high, _high_recv) = within(session.accept_stream()).await.expect("accept");
    low.set_priority(-1);
    high.set_priority(5);
    // The test runtime has one thread, and both writes fit in the send buffers, so both are
    // queued before the writer runs.
    low.write_chunks(&mut [Bytes::from(vec![1; 40_000])])
        .await
        .expect("low");
    high.write_chunks(&mut [Bytes::from(vec![2; 40_000])])
        .await
        .expect("high");
    let mut order = Vec::new();
    let mut sent = [0, 0];
    while sent.iter().sum::<usize>() < 80_000 {
        for frame in peer.frames().await.expect("open") {
            if let Frame::Stream { id, data, .. } = frame {
                sent[usize::from(id == 4)] += data.len();
                if order.last() != Some(&id) {
                    order.push(id);
                }
            }
        }
    }
    assert_eq!(order, [4, 0]);
}

#[tokio::test]
async fn a_peer_close_ends_the_session() {
    let (session, mut peer) = raw_client(raw_parameters()).await;
    let mut buf = BytesMut::new();
    frame::put_connection_close(&mut buf, None, 3, b"gone");
    peer.send(&buf).await;
    let error = within(session.closed()).await;
    assert!(
        matches!(&error, Error::ApplicationClosed { code: 3, reason, remote: true } if reason == "gone"),
        "{error}"
    );
    // The session ends the connection without frames.
    assert!(peer.frames().await.is_none());
}

#[tokio::test]
async fn a_record_too_large_is_a_frame_encoding_error() {
    let (_session, mut peer) = raw_client(raw_parameters()).await;
    let mut size = BytesMut::new();
    put_varint(&mut size, 64 * 1024 + 1);
    let raw = peer.writer.raw();
    raw.write_all(&size).await.expect("write");
    raw.flush().await.expect("flush");
    assert_eq!(
        peer.transport_close().await,
        TransportErrorCode::FRAME_ENCODING_ERROR
    );
}

#[tokio::test]
async fn an_end_of_stream_loses_the_connection() {
    let (session, peer) = raw_client(raw_parameters()).await;
    drop(peer);
    let error = within(session.closed()).await;
    assert!(matches!(error, Error::ConnectionLost(_)), "{error}");
}

#[tokio::test]
async fn reads_after_stop_fail_and_late_data_is_discarded() {
    let (session, mut peer) = raw_client(raw_parameters()).await;
    peer.send(&stream_frame(0, 0, b"early", false)).await;
    let (_send, mut recv) = within(session.accept_stream()).await.expect("accept");
    recv.stop(5);
    let frame = peer
        .until(|frame| matches!(frame, Frame::StopSending { .. }))
        .await;
    assert_eq!(frame, Frame::StopSending { id: 0, code: 5 });
    // Data still in flight is accepted and discarded.
    peer.send(&stream_frame(0, 5, b"late", false)).await;
    let error = recv.read_chunk().await.expect_err("stopped");
    assert!(
        matches!(
            error,
            Error::StreamStopped {
                code: 5,
                remote: false
            }
        ),
        "{error}"
    );
    // The session stays open: a ping sent after the late data is answered, with no
    // CONNECTION_CLOSE before the answer.
    let mut ping = BytesMut::new();
    frame::put_ping(&mut ping, frame::PING, 0);
    peer.send(&ping).await;
    loop {
        let frames = peer.frames().await.expect("the connection is open");
        assert!(
            !frames
                .iter()
                .any(|frame| matches!(frame, Frame::ConnectionClose { .. })),
            "{frames:?}"
        );
        if frames.contains(&Frame::PingResponse(0)) {
            break;
        }
    }
}

#[tokio::test]
async fn an_aborted_session_gives_up_a_write_the_peer_does_not_read() {
    // A small pipe, which the response fills while the peer is not reading.
    let (a, b) = tokio::io::duplex(4096);
    let (reader, writer) = record::stream(Buffered::new(a), 64 * 1024);
    let mut peer = RawPeer { reader, writer };
    let server = tokio::spawn(Session::over_stream(
        Buffered::new(b),
        Role::Server,
        server_config(),
    ));
    peer.send_parameters(&raw_parameters()).await;
    let session = within(server).await.expect("join").expect("handshake");
    peer.send(&stream_frame(0, 0, b"hi", true)).await;
    let (mut send, _recv) = within(session.accept_stream()).await.expect("accept");
    send.write_chunks(&mut [Bytes::from(vec![0; 60_000])])
        .await
        .expect("queued");
    tokio::task::yield_now().await;

    // The peer ends its side without reading: the server's reader sees the end and aborts.
    peer.writer.raw().shutdown().await.expect("shutdown");
    let error = within(session.closed()).await;
    assert!(matches!(error, Error::ConnectionLost(_)), "{error}");

    // The writer gave up: what was in the pipe arrives, then the end, not the rest.
    let mut received = 0;
    while let Ok(Some(record)) = within(peer.reader.read_record()).await {
        let mut parser = Parser::new(record);
        while parser.has_more() {
            if let Ok((_, Frame::Stream { data, .. })) = parser.next_frame() {
                received += data.len();
            }
        }
    }
    assert!(received < 60_000, "{received} bytes arrived");
}

#[tokio::test(start_paused = true)]
async fn a_closing_session_gives_up_a_write_the_peer_does_not_read() {
    // A small pipe, which the response fills while the peer is not reading.
    let (a, b) = tokio::io::duplex(4096);
    let (reader, writer) = record::stream(Buffered::new(a), 64 * 1024);
    let mut peer = RawPeer { reader, writer };
    let server = tokio::spawn(Session::over_stream(
        Buffered::new(b),
        Role::Server,
        server_config(),
    ));
    peer.send_parameters(&raw_parameters()).await;
    let session = within(server).await.expect("join").expect("handshake");
    peer.send(&stream_frame(0, 0, b"hi", true)).await;
    let (mut send, _recv) = within(session.accept_stream()).await.expect("accept");
    send.write_chunks(&mut [Bytes::from(vec![0; 60_000])])
        .await
        .expect("queued");
    tokio::task::yield_now().await;

    // The writer is stuck on the full pipe when the session closes, and the peer still does not
    // read: past the close timeout and the time to drain, the session gives the connection up.
    session.close(0, "bye");
    let close_timeout = Config::default().close_timeout;
    tokio::time::sleep(close_timeout + super::session::DRAIN_TIMEOUT + Duration::from_secs(1))
        .await;

    // What was in the pipe arrives, then the end: neither the rest of the data, which reading
    // would have let through had the writer still been waiting, nor the CONNECTION_CLOSE after it.
    let mut received = 0;
    while let Ok(Some(record)) = peer.reader.read_record().await {
        let mut parser = Parser::new(record);
        while parser.has_more() {
            match parser.next_frame() {
                Ok((_, Frame::Stream { data, .. })) => received += data.len(),
                Ok((_, frame @ Frame::ApplicationClose { .. })) => {
                    panic!("the writer did not give up: {frame:?}");
                }
                _ => {}
            }
        }
    }
    assert!(received < 60_000, "{received} bytes arrived");
}
