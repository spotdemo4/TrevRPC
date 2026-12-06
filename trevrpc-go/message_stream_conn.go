package trevrpc

import (
	"context"
	"io"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/webtransport-go"
)

// This file is the transport surface of message streams (see "Message
// Streams" in the protocol specification): the unidirectional streams of a
// native QUIC connection or a WebTransport session, behind one interface, so
// that the sender, the receiver and their tests do not care which it is.

// uniReceiveStream is a unidirectional stream the peer opened.
type uniReceiveStream interface {
	io.Reader
	// stop tells the peer to stop sending (QUIC STOP_SENDING) with
	// streamErrorCancelled, and unblocks a pending Read.
	stop()
}

// uniSendStream is a unidirectional stream this side opened.
type uniSendStream interface {
	io.Writer
	// tryWrite queues all of p without blocking and reports whether it did.
	// A false result queued nothing, so the caller writes p with Write. It
	// queues only what the transport would send at once anyway: a write it
	// accepts is as good as sent, and the stream is finished right after it.
	tryWrite(p []byte) bool
	// Close finishes the stream: FIN, after what was written.
	Close() error
	// abandon resets the stream (QUIC RESET_STREAM) with streamErrorCancelled,
	// which drops what the peer has not received yet and unblocks a pending
	// Write. It is safe on a stream that already ended, and from any goroutine.
	abandon()
	// setPriority gives the stream the call's priority, where the transport
	// has stream priorities.
	setPriority(callPriority)
}

// uniStreams opens and accepts the unidirectional streams of one connection or
// session.
type uniStreams interface {
	// acceptUniStream blocks until the peer opens a unidirectional stream.
	acceptUniStream(context.Context) (uniReceiveStream, error)
	// openUniStream blocks until the peer's stream limit allows another
	// unidirectional stream, and opens it.
	openUniStream(context.Context) (uniSendStream, error)
}

// quicUniStreams is the unidirectional streams of a native QUIC connection.
type quicUniStreams struct{ conn *quic.Conn }

func (q quicUniStreams) acceptUniStream(ctx context.Context) (uniReceiveStream, error) {
	stream, err := q.conn.AcceptUniStream(ctx)
	if err != nil {
		return nil, err
	}
	// Streams are accepted as the peer opens them, so the peer gets the credit
	// back once a stream completes, as for the bidirectional streams. This
	// only has an effect on a listener that requires the release.
	stream.ReleaseStreamCredit()
	return quicUniReceive{stream}, nil
}

func (q quicUniStreams) openUniStream(ctx context.Context) (uniSendStream, error) {
	stream, err := q.conn.OpenUniStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	return quicUniSend{stream}, nil
}

type quicUniReceive struct{ *quic.ReceiveStream }

func (s quicUniReceive) stop() { s.CancelRead(streamErrorCancelled) }

type quicUniSend struct{ *quic.SendStream }

// quicQueuedWrite is the largest write tryWrite queues on a native QUIC
// stream: the smallest packet QUIC allows, so that the write fits in one.
// quic-go's Write copies a write that fits in a packet and returns at once,
// but holds a larger one until it has sent all of it but the last packet.
// TryWriteAll queues a write of any size the peer's flow control allows, so
// a large message would be finished long before QUIC sent it, and supersede
// could no longer reset it however long it then waited behind the congestion
// window. Written with Write instead, it stays abandonable until QUIC has
// sent it.
const quicQueuedWrite = 1200

func (s quicUniSend) tryWrite(p []byte) bool {
	return len(p) <= quicQueuedWrite && s.TryWriteAll(p) == nil
}
func (s quicUniSend) abandon() { s.CancelWrite(streamErrorCancelled) }
func (s quicUniSend) setPriority(priority callPriority) {
	setStreamPriority(s.SendStream, priority)
}

// webTransportUniStreams is the unidirectional streams of a WebTransport
// session. webtransport-go writes the session's stream header (the stream type
// and the session ID) in front of the first write itself.
type webTransportUniStreams struct{ session *webtransport.Session }

func (w webTransportUniStreams) acceptUniStream(ctx context.Context) (uniReceiveStream, error) {
	stream, err := w.session.AcceptUniStream(ctx)
	if err != nil {
		return nil, err
	}
	return webTransportUniReceive{stream}, nil
}

func (w webTransportUniStreams) openUniStream(ctx context.Context) (uniSendStream, error) {
	stream, err := w.session.OpenUniStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	return webTransportUniSend{stream}, nil
}

type webTransportUniReceive struct{ *webtransport.ReceiveStream }

func (s webTransportUniReceive) stop() { s.CancelRead(streamErrorCancelled) }

type webTransportUniSend struct{ *webtransport.SendStream }

// tryWrite never queues: the WebTransport stream has no non-blocking write,
// and its first write may have to wait to send the stream header.
func (s webTransportUniSend) tryWrite([]byte) bool { return false }
func (s webTransportUniSend) abandon()             { s.CancelWrite(streamErrorCancelled) }

// setPriority does nothing: webtransport-go has no stream priorities.
func (s webTransportUniSend) setPriority(callPriority) {}

// uniStreamsOf returns the unidirectional streams of conn if it is a native
// QUIC connection or a WebTransport session, and nil for any other
// datagramConn, such as a test double.
func uniStreamsOf(conn datagramConn) uniStreams {
	switch conn := conn.(type) {
	case *quic.Conn:
		return quicUniStreams{conn}
	case *webtransport.Session:
		return webTransportUniStreams{conn}
	default:
		return nil
	}
}
