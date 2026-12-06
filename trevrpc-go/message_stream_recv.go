package trevrpc

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// This file is the receiving half of message streams (see "Receiving Message
// Streams" in the protocol specification). One accept loop per connection or
// session (datagramMux.acceptLoop) takes every unidirectional stream the peer
// opens and reads each one's prefix on a goroutine of its own, so a slow stream
// never holds up another. A stream that belongs to a call with message streams
// is read to its end there, and its message is queued in the call's
// datagramSink, merged with the datagram messages, in arrival order.

// messageStreamLimit is how many message streams a call has open at the same
// time in a direction: the sender's cap on unfinished streams, and the number
// a receiver reads for a call before it waits for the call to take messages.
// The Rust runtime uses the same value.
const messageStreamLimit = 16

// bodyBudget is the cumulative limit of the bytes a call's direction may
// charge, shared by the reader of the call's stream and the readers of its
// message streams, which run on goroutines of their own.
type bodyBudget struct {
	used atomic.Int64
	// max is the limit, negative for none.
	max int64
}

// errRequestBodyLimit is the error of a request that charged more than the
// cumulative limit of limit bytes, whether on the call's stream or on a message
// stream.
func errRequestBodyLimit(limit int64) error {
	return ResourceExhausted(fmt.Sprintf("request stream exceeded maximum body size of %d bytes", limit))
}

// newBodyBudget returns a budget of limit bytes, negative for none, with used
// bytes already charged.
func newBodyBudget(limit, used int) *bodyBudget {
	b := &bodyBudget{max: int64(limit)}
	b.used.Store(int64(used))
	return b
}

// charge adds n bytes, and reports an error when that goes over the limit.
func (b *bodyBudget) charge(n int) error {
	used := b.used.Add(int64(n))
	if b.max >= 0 && used > b.max {
		return errRequestBodyLimit(b.max)
	}
	return nil
}

// messageStreamIntake is the receiving side of a call's message streams. It
// belongs to the call's datagramSink, which holds the messages it hands over.
type messageStreamIntake struct {
	mux  *datagramMux
	sink *datagramSink
	// maxFrameSize and budget are the limits the call's message streams are
	// read under: the budget is the call's, shared with its own stream.
	maxFrameSize int
	budget       *bodyBudget
	// permits bounds the streams of the call that are being read or whose
	// message waits in the sink: a stream takes one before it reads anything
	// but its prefix, and the sink gives it back when the call takes the
	// message. Streams past the bound stay unread, so QUIC flow control, and
	// the peer's stream credit, slow the sender down; nothing is dropped.
	permits chan struct{}
	// done is closed when the direction ends, which stops the streams that
	// wait for a permit.
	done     chan struct{}
	doneOnce sync.Once

	mu sync.Mutex
	// reading are the streams being read, which end() stops: one that holds
	// a permit and waits for the rest of a frame the peer stalled on would
	// otherwise outlive the call. ended says end ran, so no stream is added.
	reading map[uniReceiveStream]struct{}
	ended   bool
	// counted is how many streams of the direction the call has counted, the
	// ones that were read to their end; see awaitStreams.
	counted uint64
	awaited uint64
	reached chan struct{}
}

// enableMessageStreams lets the call receive message streams: the direction
// must be a stream of messages, which is to say the flow has a sink. It is
// called before the peer can have been told that the call accepts them.
// maxFrameSize and budget are the limits that apply to the call's stream, and
// the streams share them.
func (f *datagramFlow) enableMessageStreams(maxFrameSize int, budget *bodyBudget) {
	if f == nil || f.sink == nil || f.mux.uni == nil {
		return
	}
	f.sink.intake.Store(&messageStreamIntake{
		mux:          f.mux,
		sink:         f.sink,
		maxFrameSize: maxFrameSize,
		budget:       budget,
		permits:      make(chan struct{}, messageStreamLimit),
		done:         make(chan struct{}),
		reading:      make(map[uniReceiveStream]struct{}),
	})
}

// receivesMessageStreams reports whether the call takes message streams in its
// receiving direction.
func (f *datagramFlow) receivesMessageStreams() bool {
	return f != nil && f.sink != nil && f.sink.intake.Load() != nil
}

// isProtocolError reports whether err, from reading a message stream, is the
// stream's content being wrong, which fails the call, as opposed to the stream
// failing, which drops it.
func isProtocolError(err error) bool {
	if _, ok := errors.AsType[*frameDecodeError](err); ok {
		return true
	}
	if _, ok := errors.AsType[*FrameTooLargeError](err); ok {
		return true
	}
	_, ok := errors.AsType[*Status](err)
	return ok
}

// serve reads one message stream of the call, whose prefix reader already
// read, and queues its message. It stops the stream when the call does not take
// it. It runs on the goroutine of the stream.
func (in *messageStreamIntake) serve(ctx context.Context, stream uniReceiveStream, reader *frameReader) {
	select {
	case in.permits <- struct{}{}:
	case <-in.done:
		stream.stop()
		return
	case <-ctx.Done():
		return
	}
	queued := false
	defer func() {
		if !queued {
			<-in.permits
		}
	}()
	if !in.startReading(stream) {
		stream.stop()
		return
	}
	defer in.stopReading(stream)

	reader.maxFrameSize = in.maxFrameSize
	reader.budget = in.budget
	reader.chargeMessages = true
	reader.inflate = in.sink.inflate
	message, err := reader.readMessageStreamMessage()
	if err != nil {
		if isProtocolError(err) {
			in.sink.fail(err)
			stream.stop()
		}
		// Any other error is the stream's own, a reset or a closed
		// connection, and drops it silently.
		return
	}
	if queued = in.sink.pushStream(message.payload, reader.lastArrival()); !queued {
		stream.stop()
	}
}

// awaitStreams returns a channel that is closed once the call counted count
// message streams, or nil if it has.
func (in *messageStreamIntake) awaitStreams(count uint64) <-chan struct{} {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.counted >= count {
		return nil
	}
	in.awaited, in.reached = count, make(chan struct{})
	return in.reached
}

// count counts one stream read to its end, and returns the channel to close
// if it is the last one awaitStreams waits for.
func (in *messageStreamIntake) count() chan struct{} {
	in.mux.streamMessages.Add(1)
	in.mu.Lock()
	defer in.mu.Unlock()
	in.counted++
	reached := in.reached
	if reached == nil || in.counted < in.awaited {
		return nil
	}
	in.reached = nil
	return reached
}

// end ends the direction: the streams that wait for a permit are stopped, and
// later ones are stopped as they arrive. It is safe to call repeatedly.
func (in *messageStreamIntake) end() {
	in.doneOnce.Do(func() { close(in.done) })
	in.mu.Lock()
	in.ended = true
	reading := in.reading
	in.reading = nil
	in.mu.Unlock()
	// Streams that are mid-read fail their read, and their goroutines exit.
	for stream := range reading {
		stream.stop()
	}
}

// startReading records that stream is being read, and reports false if the
// direction already ended.
func (in *messageStreamIntake) startReading(stream uniReceiveStream) bool {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.ended {
		return false
	}
	in.reading[stream] = struct{}{}
	return true
}

// stopReading forgets stream, whose read is over.
func (in *messageStreamIntake) stopReading(stream uniReceiveStream) {
	in.mu.Lock()
	delete(in.reading, stream)
	in.mu.Unlock()
}

// startMessageStreams starts accepting the connection's unidirectional streams,
// if it has any, unless it already does. A mux does so when its first flow is
// registered; a server starts it with the connection instead, so that streams
// of an unknown type are stopped even before the first call.
func (m *datagramMux) startMessageStreams() {
	if m.uni != nil {
		m.acceptOnce.Do(func() { go m.acceptLoop() })
	}
}

// acceptLoop takes the connection's unidirectional streams as the peer opens
// them, each to a goroutine of its own, until the connection ends.
func (m *datagramMux) acceptLoop() {
	for {
		stream, err := m.uni.acceptUniStream(m.ctx)
		if err != nil {
			return
		}
		go m.serveUniStream(stream)
	}
}

// serveUniStream reads the prefix of a unidirectional stream the peer opened and
// gives the stream to its call. It stops, and ignores, a stream that is not a
// message stream of any call, and one whose call does not take message streams:
// an unknown or ended flow, a direction that does not stream, a call that did
// not negotiate them.
func (m *datagramMux) serveUniStream(stream uniReceiveStream) {
	// The reader buffers the stream, so the prefix and the frames behind it
	// come from one read; the frame limits are the call's, set once it is known.
	reader := newFrameReader(stream, DefaultMaxFrameSize, -1)
	reader.readAhead = true
	if !m.server {
		// The client hands the arrival of each response message to RecvTimed.
		reader.recordArrivals()
	}
	id, err := readMessageStreamPrefix(reader)
	if err != nil {
		if errors.Is(err, errMessageStreamIgnored) {
			stream.stop()
		}
		return
	}
	m.mu.Lock()
	flow := m.flows[id]
	m.mu.Unlock()
	if !flow.receivesMessageStreams() {
		stream.stop()
		return
	}
	flow.sink.intake.Load().serve(m.ctx, stream, reader)
}
