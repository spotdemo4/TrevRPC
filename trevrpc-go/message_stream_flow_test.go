package trevrpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/quicvarint"
)

// This file tests the message stream machinery of a mux, receiving and
// sending, against doubles of the unidirectional streams of a connection.

var errFakeAbandoned = errors.New("fake stream abandoned")

// fakeUniReceive is a unidirectional stream the peer opened.
type fakeUniReceive struct {
	r       io.Reader
	stopped chan struct{}
	once    sync.Once
}

func newFakeUniReceive(r io.Reader) *fakeUniReceive {
	return &fakeUniReceive{r: r, stopped: make(chan struct{})}
}

func (s *fakeUniReceive) Read(p []byte) (int, error) {
	select {
	case <-s.stopped:
		return 0, &quic.StreamError{ErrorCode: streamErrorCancelled}
	default:
	}
	return s.r.Read(p)
}

func (s *fakeUniReceive) stop() {
	s.once.Do(func() {
		close(s.stopped)
		// Like a real stream, stopping it fails a pending read.
		if closer, ok := s.r.(io.Closer); ok {
			_ = closer.Close()
		}
	})
}

// fakeUniSend is a unidirectional stream this side opened.
type fakeUniSend struct {
	mu         sync.Mutex
	buf        []byte
	tryOK      bool
	gate       chan struct{}
	closed     bool
	abandoned  chan struct{}
	abandonOne sync.Once
	priorities []callPriority
}

func (s *fakeUniSend) Write(p []byte) (int, error) {
	if s.gate != nil {
		select {
		case <-s.gate:
		case <-s.abandoned:
			return 0, errFakeAbandoned
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.buf = append(s.buf, p...)
	return len(p), nil
}

func (s *fakeUniSend) tryWrite(p []byte) bool {
	if !s.tryOK {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.buf = append(s.buf, p...)
	return true
}

func (s *fakeUniSend) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func (s *fakeUniSend) abandon() { s.abandonOne.Do(func() { close(s.abandoned) }) }

func (s *fakeUniSend) setPriority(priority callPriority) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.priorities = append(s.priorities, priority)
}

func (s *fakeUniSend) wasAbandoned() bool {
	select {
	case <-s.abandoned:
		return true
	default:
		return false
	}
}

func (s *fakeUniSend) written() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.buf)
}

// fakeUniStreams is the unidirectional streams of a connection that tests drive
// by hand.
type fakeUniStreams struct {
	incoming chan uniReceiveStream
	// tryOK and gated say how the streams it opens write: a stream that is
	// gated blocks its Write until its gate is closed.
	tryOK, gated bool

	mu     sync.Mutex
	opened []*fakeUniSend
}

func newFakeUniStreams() *fakeUniStreams {
	return &fakeUniStreams{incoming: make(chan uniReceiveStream, 256), tryOK: true}
}

func (f *fakeUniStreams) acceptUniStream(ctx context.Context) (uniReceiveStream, error) {
	select {
	case stream := <-f.incoming:
		return stream, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (f *fakeUniStreams) openUniStream(ctx context.Context) (uniSendStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stream := &fakeUniSend{tryOK: f.tryOK, abandoned: make(chan struct{})}
	if f.gated {
		stream.gate = make(chan struct{})
	}
	f.mu.Lock()
	f.opened = append(f.opened, stream)
	f.mu.Unlock()
	return stream, nil
}

func (f *fakeUniStreams) streams() []*fakeUniSend {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*fakeUniSend(nil), f.opened...)
}

// deliver makes a unidirectional stream with the bytes data arrive.
func (f *fakeUniStreams) deliver(data []byte) *fakeUniReceive {
	stream := newFakeUniReceive(bytes.NewReader(data))
	f.incoming <- stream
	return stream
}

// deliverReader makes a unidirectional stream that r feeds arrive.
func (f *fakeUniStreams) deliverReader(r io.Reader) *fakeUniReceive {
	stream := newFakeUniReceive(r)
	f.incoming <- stream
	return stream
}

// messageStreamOf is the bytes of a message stream of flow that carries body.
func messageStreamOf(flow uint64, body string) []byte {
	return appendMessageStream(nil, flow, rawMessage([]byte(body)))
}

// meshWithStreams returns a mux over uni, a server's or a client's.
func meshWithStreams(t *testing.T, server bool, uni *fakeUniStreams) *datagramMux {
	t.Helper()
	conn := newFakeDatagramConn()
	mux := newClientMux(conn)
	if server {
		mux = newServerMux(conn)
	}
	mux.uni = uni
	t.Cleanup(mux.close)
	return mux
}

// receivingFlow registers a flow that receives message streams.
func receivingFlow(t *testing.T, mux *datagramMux, id uint64, budget *bodyBudget) *datagramFlow {
	t.Helper()
	flow, err := mux.register(id, true, 1024, nil)
	if err != nil {
		t.Fatal(err)
	}
	flow.enableMessageStreams(1024, budget)
	return flow
}

func waitStopped(t *testing.T, stream *fakeUniReceive, what string) {
	t.Helper()
	select {
	case <-stream.stopped:
	case <-time.After(testTimeout):
		t.Fatalf("%s was not stopped", what)
	}
}

func TestMessageStreamsReachTheSinkOfTheirFlowInArrivalOrder(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, true, uni)
	flow := receivingFlow(t, mux, 5, nil)

	for _, body := range []string{"one", "two", "three"} {
		uni.deliver(messageStreamOf(5, body))
		if got := takeMessage(t, flow.sink); got != body {
			t.Fatalf("message = %q, want %q", got, body)
		}
	}
	if got := mux.streamMessages.Load(); got != 3 {
		t.Fatalf("mux counted %d message stream messages, want 3", got)
	}
	// An unknown frame in front of the message is skipped.
	stream := appendMessageStreamPrefix(nil, 5)
	stream = appendFrameHeader(stream, frameType(0x1f*3+0x21), 2)
	stream = append(stream, 'x', 'y')
	stream = append(stream, rawMessage([]byte("after")).frame...)
	uni.deliver(stream)
	if got := takeMessage(t, flow.sink); got != "after" {
		t.Fatalf("message = %q after an unknown frame", got)
	}
}

func TestStreamsThatBelongToNoCallAreStoppedAndTheConnectionCarriesOn(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, true, uni)
	flow := receivingFlow(t, mux, 5, nil)
	// A call that only sends, one that never negotiated, and one that ended.
	if _, err := mux.register(6, false, 1024, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := mux.register(7, true, 1024, nil); err != nil {
		t.Fatal(err)
	}
	ended := receivingFlow(t, mux, 8, nil)
	ended.endReceive(context.Background(), 0, nil)

	grease := quicvarint.Append(nil, 0x1f*7+0x21)
	grease = quicvarint.Append(grease, 5)
	cases := map[string][]byte{
		"an unknown stream type":                 append(grease, rawMessage([]byte("grease")).frame...),
		"flow 0":                                 messageStreamOf(0, "zero"),
		"a stream that ends before its flow ID":  {messageStreamType},
		"an unknown flow":                        messageStreamOf(99, "unknown"),
		"a call whose direction does not stream": messageStreamOf(6, "sender"),
		"a call that did not negotiate them":     messageStreamOf(7, "unnegotiated"),
		"a call whose direction ended":           messageStreamOf(8, "late"),
	}
	for name, data := range cases {
		waitStopped(t, uni.deliver(data), name)
	}
	if message, ok := flow.sink.pop(); ok {
		t.Fatalf("a stream of no call delivered %q", message)
	}
	if err := flow.sink.failed(); err != nil {
		t.Fatalf("ignored streams failed the call: %v", err)
	}

	uni.deliver(messageStreamOf(5, "still works"))
	if got := takeMessage(t, flow.sink); got != "still works" {
		t.Fatalf("message = %q", got)
	}
}

func TestADirectionWaitsForTheMessageStreamsItsCountAnnounced(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, true, uni)
	flow := receivingFlow(t, mux, 5, nil)

	ended := make(chan struct{})
	go func() {
		flow.endReceiveCounts(context.Background(), 0, 3, nil)
		close(ended)
	}()
	notEnded := func(when string) {
		t.Helper()
		select {
		case <-ended:
			t.Fatalf("the direction ended %s", when)
		case <-time.After(50 * time.Millisecond):
		}
	}
	notEnded("with no stream counted")
	uni.deliver(messageStreamOf(5, "a"))
	uni.deliver(messageStreamOf(5, "b"))
	takeMessage(t, flow.sink)
	notEnded("one stream short")
	uni.deliver(messageStreamOf(5, "c"))
	select {
	case <-ended:
	case <-time.After(testTimeout):
		t.Fatal("the direction did not end once every counted stream arrived")
	}
	// What arrived is delivered, in order; later streams are stopped.
	if got := takeMessage(t, flow.sink); got == "" {
		t.Fatal("empty message")
	}
	late := uni.deliver(messageStreamOf(5, "late"))
	waitStopped(t, late, "a stream after the direction ended")
	if !flow.sink.ended() {
		t.Fatal("the sink is still open")
	}
}

func TestTheWaitForMessageStreamsEndsWithTheCall(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, true, uni)

	for id, name := range []string{"the call's context", "the caller's stop"} {
		ctx, cancel := context.WithCancel(context.Background())
		stop := make(chan struct{})
		end := cancel
		if id == 1 {
			end = func() { close(stop) }
		}
		flow := receivingFlow(t, mux, uint64(id+1), nil)
		ended := make(chan struct{})
		go func() {
			flow.endReceiveCounts(ctx, 0, 1000, stop)
			close(ended)
		}()
		select {
		case <-ended:
			t.Fatalf("the wait ended before %s did", name)
		case <-time.After(50 * time.Millisecond):
		}
		end()
		select {
		case <-ended:
		case <-time.After(testTimeout):
			t.Fatalf("ending %s did not end the wait", name)
		}
		cancel()
	}
}

func TestAStreamThatFailsIsDroppedAndTheNextOneIsRead(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, true, uni)
	flow := receivingFlow(t, mux, 5, nil)

	// More resets than the call has permits: none of them may leak one.
	for range 3 * messageStreamLimit {
		prefix := appendMessageStreamPrefix(nil, 5)
		uni.deliverReader(io.MultiReader(bytes.NewReader(prefix), errReader{&quic.StreamError{ErrorCode: streamErrorCancelled, Remote: true}}))
	}
	uni.deliver(messageStreamOf(5, "survivor"))
	if got := takeMessage(t, flow.sink); got != "survivor" {
		t.Fatalf("message = %q", got)
	}
	if err := flow.sink.failed(); err != nil {
		t.Fatalf("a reset stream failed the call: %v", err)
	}
	if got := flow.sink.intake.Load().counted; got != 1 {
		t.Fatalf("counted %d streams, want only the one read to its end", got)
	}
}

type errReader struct{ err error }

func (r errReader) Read([]byte) (int, error) { return 0, r.err }

func TestACallReadsOnlyAsManyMessageStreamsAsItHasPermitsAndLosesNone(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, true, uni)
	flow := receivingFlow(t, mux, 5, nil)

	const total = messageStreamLimit + 4
	for i := range total {
		uni.deliver(messageStreamOf(5, string(rune('a'+i))))
	}
	eventually(t, "the call's permits to be taken", func() bool {
		flow.sink.mu.Lock()
		defer flow.sink.mu.Unlock()
		return flow.sink.count == messageStreamLimit
	})
	time.Sleep(50 * time.Millisecond)
	flow.sink.mu.Lock()
	queued := flow.sink.count
	flow.sink.mu.Unlock()
	if queued != messageStreamLimit {
		t.Fatalf("%d messages were queued, want %d: the rest wait unread", queued, messageStreamLimit)
	}
	// Taking messages lets the others in, and none is dropped.
	seen := map[string]bool{}
	deadline := time.After(testTimeout)
	for len(seen) < total {
		if message, ok := flow.sink.pop(); ok {
			seen[string(message)] = true
			continue
		}
		select {
		case <-flow.sink.wake:
		case <-deadline:
			t.Fatalf("only %d of %d messages arrived", len(seen), total)
		}
	}
}

func TestProtocolErrorsOfAMessageStreamFailTheCall(t *testing.T) {
	two := appendMessageStreamPrefix(nil, 5)
	two = append(two, rawMessage([]byte("a")).frame...)
	two = append(two, rawMessage([]byte("b")).frame...)
	none := appendMessageStreamPrefix(nil, 5)
	streamCompressed := append(appendMessageStreamPrefix(nil, 5), appendFrameHeader(nil, frameTypeZstdStreamMessage, 1)...)
	streamCompressed = append(streamCompressed, 0)
	counted := append(appendMessageStreamPrefix(nil, 5), appendStreamCountFrame(nil, 1)...)
	truncated := append(appendMessageStreamPrefix(nil, 5), appendFrameHeader(nil, frameTypeMessage, 10)...)
	truncated = append(truncated, 'x')
	oversized := rawMessage(bytes.Repeat([]byte("x"), 2000)).frame

	for name, test := range map[string]struct {
		stream []byte
		check  func(error) bool
	}{
		"a second message":              {two, func(err error) bool { _, ok := errors.AsType[*frameDecodeError](err); return ok }},
		"no message":                    {none, func(err error) bool { _, ok := errors.AsType[*frameDecodeError](err); return ok }},
		"a ZSTD_STREAM_MESSAGE":         {streamCompressed, func(err error) bool { _, ok := errors.AsType[*frameDecodeError](err); return ok }},
		"a STREAM_COUNT":                {counted, func(err error) bool { _, ok := errors.AsType[*frameDecodeError](err); return ok }},
		"a stream that ends in a frame": {truncated, func(err error) bool { _, ok := errors.AsType[*frameDecodeError](err); return ok }},
		"a frame over the frame size": {append(appendMessageStreamPrefix(nil, 5), oversized...), func(err error) bool {
			_, ok := errors.AsType[*FrameTooLargeError](err)
			return ok
		}},
	} {
		t.Run(name, func(t *testing.T) {
			uni := newFakeUniStreams()
			mux := meshWithStreams(t, true, uni)
			flow := receivingFlow(t, mux, 5, nil)
			uni.deliver(test.stream)
			select {
			case <-flow.sink.failedSignal:
			case <-time.After(testTimeout):
				t.Fatal("the call did not fail")
			}
			if err := flow.sink.failed(); !test.check(err) {
				t.Fatalf("failure = %T %v", err, err)
			}
		})
	}
}

func TestAnOversizedFrameFailsBeforeItsPayloadIsRead(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, true, uni)
	flow := receivingFlow(t, mux, 5, nil)

	reader, writer := io.Pipe()
	t.Cleanup(func() { _ = writer.Close() })
	uni.deliverReader(reader)
	header := appendMessageStreamPrefix(nil, 5)
	header = appendFrameHeader(header, frameTypeMessage, 1<<20)
	// The payload never comes: the stream fails on the declared length alone.
	go func() { _, _ = writer.Write(header) }()
	select {
	case <-flow.sink.failedSignal:
	case <-time.After(testTimeout):
		t.Fatal("the call did not fail on the declared length")
	}
	if _, ok := errors.AsType[*FrameTooLargeError](flow.sink.failed()); !ok {
		t.Fatalf("failure = %v", flow.sink.failed())
	}
}

func TestMessageStreamsShareTheCallsCumulativeBodyLimit(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, true, uni)
	// 10 bytes for the call, 4 of them already charged by its own stream.
	flow := receivingFlow(t, mux, 5, newBodyBudget(10, 4))

	uni.deliver(messageStreamOf(5, "abc"))
	if got := takeMessage(t, flow.sink); got != "abc" {
		t.Fatalf("message = %q", got)
	}
	uni.deliver(messageStreamOf(5, "defgh"))
	select {
	case <-flow.sink.failedSignal:
	case <-time.After(testTimeout):
		t.Fatal("a stream over the shared limit did not fail the call")
	}
	if status := StatusFromError(flow.sink.failed()); status.Code != CodeResourceExhausted {
		t.Fatalf("failure = %v, want ResourceExhausted", status)
	}
}

func TestUnknownFramesOfAMessageStreamAreChargedToTheCallsLimit(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, true, uni)
	flow := receivingFlow(t, mux, 5, newBodyBudget(20, 0))

	// Each unknown frame costs its header and payload, so a stream cannot make
	// the receiver skip without bound.
	stream := appendMessageStreamPrefix(nil, 5)
	for range 8 {
		stream = appendFrameHeader(stream, frameType(0x1f*3+0x21), 4)
		stream = append(stream, 1, 2, 3, 4)
	}
	stream = append(stream, rawMessage([]byte("x")).frame...)
	uni.deliver(stream)
	select {
	case <-flow.sink.failedSignal:
	case <-time.After(testTimeout):
		t.Fatal("skipped frames were not charged")
	}
	if status := StatusFromError(flow.sink.failed()); status.Code != CodeResourceExhausted {
		t.Fatalf("failure = %v, want ResourceExhausted", status)
	}
}

// sendingFlow registers a flow that sends message streams, enabled as given.
func sendingFlow(t *testing.T, mux *datagramMux, enabled bool) *datagramFlow {
	t.Helper()
	flow := mux.allocate(false, 1024, nil)
	flow.enableMessageStreamSending(enabled)
	return flow
}

func batchOf(bodies ...string) []encodedMessage {
	batch := make([]encodedMessage, len(bodies))
	for i, body := range bodies {
		batch[i] = rawMessage([]byte(body))
	}
	return batch
}

func TestEachMessageGoesOnAMessageStreamOfItsOwnWithItsFlowAndFIN(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, false, uni)
	flow := sendingFlow(t, mux, true)
	flow.setPriority(callPriority{Urgency: 1, Incremental: true})

	if err := flow.sendMessageStreams(context.Background(), batchOf("one", "two")); err != nil {
		t.Fatal(err)
	}
	streams := uni.streams()
	if len(streams) != 2 {
		t.Fatalf("%d streams opened, want one per message", len(streams))
	}
	for i, want := range []string{"one", "two"} {
		written := streams[i].written()
		id, message, _, err := decodeMessageStream(written, 1024, -1, nil)
		if err != nil || id != flow.id || string(message.payload) != want {
			t.Fatalf("stream %d = flow %d %q, %v; want flow %d %q", i, id, message.payload, err, flow.id, want)
		}
		streams[i].mu.Lock()
		closed, priorities := streams[i].closed, streams[i].priorities
		streams[i].mu.Unlock()
		if !closed {
			t.Fatalf("stream %d has no FIN", i)
		}
		if len(priorities) != 1 || priorities[0] != (callPriority{Urgency: 1, Incremental: true}) {
			t.Fatalf("stream %d priority = %v, want the call's", i, priorities)
		}
	}
	if err := flow.finishMessageStreams(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := flow.appendStreamCount(nil); !bytes.Equal(got, appendStreamCountFrame(nil, 2)) {
		t.Fatalf("count = %x, want STREAM_COUNT 2", got)
	}
	if err := flow.sendMessageStreams(context.Background(), batchOf("after")); err == nil {
		t.Fatal("a stream was opened after the direction ended")
	}
}

func TestACallWaitsForAFreeSlotInsteadOfOpeningMoreThanItMayAndStopsWithItsContext(t *testing.T) {
	uni := newFakeUniStreams()
	uni.tryOK, uni.gated = false, true
	mux := meshWithStreams(t, false, uni)
	flow := sendingFlow(t, mux, true)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bodies := make([]string, messageStreamLimit+1)
	for i := range bodies {
		bodies[i] = "m"
	}
	sent := make(chan error, 1)
	go func() { sent <- flow.sendMessageStreams(ctx, batchOf(bodies...)) }()

	eventually(t, "the call to open as many streams as it may", func() bool { return len(uni.streams()) == messageStreamLimit })
	select {
	case err := <-sent:
		t.Fatalf("the call did not wait for a free slot: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if got := len(uni.streams()); got != messageStreamLimit {
		t.Fatalf("%d streams are open, want at most %d", got, messageStreamLimit)
	}
	// One stream finishing frees its slot for the next message.
	close(uni.streams()[0].gate)
	eventually(t, "the waiting message to get a stream", func() bool { return len(uni.streams()) == messageStreamLimit+1 })

	// Cancelling the call ends the wait and abandons what is being written.
	cancel()
	select {
	case err := <-sent:
		if err != nil && StatusFromError(err).Code != CodeCancelled {
			t.Fatalf("send = %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("the send did not end with the call")
	}
	eventually(t, "the streams being written to be abandoned", func() bool {
		for _, stream := range uni.streams()[1:] {
			if !stream.wasAbandoned() {
				return false
			}
		}
		return true
	})
}

func TestSupersedeResetsTheStreamsBeingWrittenAndLeavesThemOutOfTheCount(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, false, uni)
	flow := sendingFlow(t, mux, true)

	// Two streams are finished, two are still being written.
	if err := flow.sendMessageStreams(context.Background(), batchOf("old 1", "old 2")); err != nil {
		t.Fatal(err)
	}
	uni.tryOK, uni.gated = false, true
	if err := flow.sendMessageStreams(context.Background(), batchOf("old 3", "old 4")); err != nil {
		t.Fatal(err)
	}
	streams := uni.streams()
	flow.supersedeMessageStreams(nil)
	// The finished streams were handed to QUIC whole and may have been read:
	// they stay, and stay counted. The ones being written are reset.
	for i, stream := range streams {
		if want := i >= 2; stream.wasAbandoned() != want {
			t.Fatalf("stream %d reset = %v, want %v", i, stream.wasAbandoned(), want)
		}
	}
	// Streams sent afterwards are not affected.
	uni.tryOK, uni.gated = true, false
	if err := flow.sendMessageStreams(context.Background(), batchOf("new")); err != nil {
		t.Fatal(err)
	}
	if err := flow.finishMessageStreams(context.Background()); err != nil {
		t.Fatal(err)
	}
	fresh := uni.streams()[4]
	if fresh.wasAbandoned() {
		t.Fatal("a stream sent after the supersede was reset")
	}
	if got := flow.appendStreamCount(nil); !bytes.Equal(got, appendStreamCountFrame(nil, 3)) {
		t.Fatalf("count = %x, want STREAM_COUNT 3", got)
	}

	// Without message streams it does nothing.
	var none *datagramFlow
	none.supersedeMessageStreams(nil)
	mux.allocate(false, 1024, nil).supersedeMessageStreams(nil)
}

func TestAnAbandonedStreamsFinishDoesNotCount(t *testing.T) {
	uni := newFakeUniStreams()
	uni.tryOK, uni.gated = false, true
	mux := meshWithStreams(t, false, uni)
	flow := sendingFlow(t, mux, true)
	if err := flow.sendMessageStreams(context.Background(), batchOf("slow")); err != nil {
		t.Fatal(err)
	}
	flow.supersedeMessageStreams(nil)
	if err := flow.finishMessageStreams(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := flow.appendStreamCount(nil); len(got) != 0 {
		t.Fatalf("count = %x, want none: the only stream was abandoned", got)
	}
}

func TestADirectionEndsOnlyOnceItsStreamsAreWritten(t *testing.T) {
	uni := newFakeUniStreams()
	uni.tryOK, uni.gated = false, true
	mux := meshWithStreams(t, false, uni)
	flow := sendingFlow(t, mux, true)
	if err := flow.sendMessageStreams(context.Background(), batchOf("slow")); err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() { finished <- flow.finishMessageStreams(context.Background()) }()
	select {
	case err := <-finished:
		t.Fatalf("the direction ended with a stream still being written: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(uni.streams()[0].gate)
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(testTimeout):
		t.Fatal("the direction did not end")
	}
	if got := flow.appendStreamCount(nil); !bytes.Equal(got, appendStreamCountFrame(nil, 1)) {
		t.Fatalf("count = %x, want STREAM_COUNT 1", got)
	}
}

func TestADroppableDirectionUsesMessageStreamsAndAnUnreliableOneFallsBackToThem(t *testing.T) {
	large := string(bytes.Repeat([]byte("L"), 64))
	conn := func() *fakeDatagramConn {
		conn := newFakeDatagramConn()
		conn.sendFunc = func(payload []byte) error {
			if len(payload) > 20 {
				return &quic.DatagramTooLargeError{MaxDatagramPayloadSize: 20}
			}
			return nil
		}
		return conn
	}

	t.Run("droppable", func(t *testing.T) {
		uni, conn := newFakeUniStreams(), conn()
		mux := newClientMux(conn)
		mux.uni = uni
		defer mux.close()
		flow := sendingFlow(t, mux, true)
		sender := &datagramSender{flow: flow, ctx: context.Background(), delivery: DeliveryDroppable}
		kept, err := sender.send(batchOf("a", large))
		if err != nil || len(kept) != 0 {
			t.Fatalf("send = %d kept, %v; want every message off the stream", len(kept), err)
		}
		if len(uni.streams()) != 2 || len(conn.sentDatagrams()) != 0 {
			t.Fatalf("%d streams and %d datagrams; want two streams and no datagram", len(uni.streams()), len(conn.sentDatagrams()))
		}
	})
	t.Run("unreliable", func(t *testing.T) {
		uni, conn := newFakeUniStreams(), conn()
		mux := newClientMux(conn)
		mux.uni = uni
		defer mux.close()
		flow := sendingFlow(t, mux, true)
		sender := &datagramSender{flow: flow, ctx: context.Background(), delivery: DeliveryUnreliable}
		kept, err := sender.send(batchOf("a", large))
		if err != nil || len(kept) != 0 {
			t.Fatalf("send = %d kept, %v", len(kept), err)
		}
		if len(uni.streams()) != 1 || len(conn.sentDatagrams()) != 1 {
			t.Fatalf("%d streams and %d datagrams; want the small message as a datagram and the large one on a stream", len(uni.streams()), len(conn.sentDatagrams()))
		}
		message, _, _, err := decodeMessageStream(uni.streams()[0].written(), 1024, -1, nil)
		if err != nil || message != flow.id {
			t.Fatalf("stream = flow %d, %v", message, err)
		}
	})
	t.Run("before the answer", func(t *testing.T) {
		uni, conn := newFakeUniStreams(), conn()
		mux := newClientMux(conn)
		mux.uni = uni
		defer mux.close()
		flow := sendingFlow(t, mux, false)
		sender := &datagramSender{flow: flow, ctx: context.Background(), delivery: DeliveryDroppable}
		kept, err := sender.send(batchOf("a", large))
		if err != nil || len(kept) != 2 || len(uni.streams()) != 0 {
			t.Fatalf("send = %d kept, %d streams, %v; want both messages left for the call's stream", len(kept), len(uni.streams()), err)
		}
		flow.acceptMessageStreams()
		if kept, err = sender.send(kept); err != nil || len(kept) != 0 || len(uni.streams()) != 2 {
			t.Fatalf("after the answer: %d kept, %d streams, %v", len(kept), len(uni.streams()), err)
		}
	})
	t.Run("peer without datagrams", func(t *testing.T) {
		uni, conn := newFakeUniStreams(), conn()
		mux := newClientMux(conn)
		mux.uni, mux.noDatagrams = uni, true
		defer mux.close()
		flow := sendingFlow(t, mux, true)
		sender := &datagramSender{flow: flow, ctx: context.Background(), delivery: DeliveryUnreliable}
		kept, err := sender.send(batchOf("a"))
		if err != nil || len(kept) != 0 || len(uni.streams()) != 1 || conn.calls() != 0 {
			t.Fatalf("send = %d kept, %d streams, %d datagram sends, %v", len(kept), len(uni.streams()), conn.calls(), err)
		}
	})
}

// TestRequestMessagesGoOnTheCallsStreamUntilTheAnswerAndOnMessageStreamsAfterIt
// runs a request upload through writeRequestFrames: the first message goes
// before the server answered, the second after, and the STREAM_COUNT leaves
// right before the end of the request.
func TestRequestMessagesGoOnTheCallsStreamUntilTheAnswerAndOnMessageStreamsAfterIt(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, false, uni)
	flow := sendingFlow(t, mux, false)
	recorder := &orderRecorder{}
	pipe := newMessagePipe[encodedMessage](context.Background())
	sender := &datagramSender{flow: flow, ctx: context.Background(), delivery: DeliveryDroppable}
	done := make(chan error, 1)
	go func() {
		done <- writeRequestFrames(context.Background(), recorder, []byte("REQUEST"), pipe, sender, DefaultMaxFrameSize)
	}()

	if err := pipe.Send(rawMessage([]byte("before"))); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the first message on the call's stream", func() bool {
		recorder.mu.Lock()
		defer recorder.mu.Unlock()
		return len(recorder.events) == 2
	})
	if len(uni.streams()) != 0 {
		t.Fatal("a message went on a message stream before the ANSWER")
	}
	flow.acceptMessageStreams()
	if err := pipe.Send(rawMessage([]byte("after"))); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the second message on a message stream", func() bool { return len(uni.streams()) == 1 })
	_ = pipe.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	if recorder.events[0] != "write REQUEST" {
		t.Fatalf("events = %q; the REQUEST goes first, on its own", recorder.events)
	}
	if want := string(appendStreamCountFrame(nil, 1)); !bytes.Equal(recorder.last, []byte(want)) {
		t.Fatalf("last write = %x, want STREAM_COUNT 1 alone", recorder.last)
	}
	if len(recorder.events) != 3 {
		t.Fatalf("events = %q, want the REQUEST, the first message and the count", recorder.events)
	}
}

func TestTheSinkReleasesAStreamsPermitWhenTheCallTakesItsMessage(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, true, uni)
	flow := receivingFlow(t, mux, 5, nil)
	in := flow.sink.intake.Load()

	uni.deliver(messageStreamOf(5, "a"))
	takeMessage(t, flow.sink)
	if got := len(in.permits); got != 0 {
		t.Fatalf("%d permits held after the call took the message, want none", got)
	}
	// A datagram message takes none.
	flow.sink.push([]byte("d"))
	if _, ok := flow.sink.pop(); !ok || len(in.permits) != 0 {
		t.Fatalf("a datagram message changed the permits: %d", len(in.permits))
	}
}

func TestEndingTheDirectionStopsAStreamStalledInsideAFrame(t *testing.T) {
	for name, end := range map[string]func(flow *datagramFlow){
		"release":  func(flow *datagramFlow) { flow.release() },
		"shutdown": func(flow *datagramFlow) { flow.sink.shutdown() },
		"close":    func(flow *datagramFlow) { flow.sink.close() },
	} {
		t.Run(name, func(t *testing.T) {
			uni := newFakeUniStreams()
			mux := meshWithStreams(t, true, uni)
			flow := receivingFlow(t, mux, 5, nil)
			in := flow.sink.intake.Load()

			// The peer sends the start of a frame and stalls.
			reader, writer := io.Pipe()
			t.Cleanup(func() { _ = writer.Close() })
			stalled := uni.deliverReader(reader)
			partial := appendFrameHeader(appendMessageStreamPrefix(nil, 5), frameTypeMessage, 100)
			go func() { _, _ = writer.Write(append(partial, "only a few bytes"...)) }()
			eventually(t, "the stream to hold a permit", func() bool { return len(in.permits) == 1 })

			end(flow)
			waitStopped(t, stalled, "the stalled stream")
			eventually(t, "the stream's goroutine to give its permit back", func() bool { return len(in.permits) == 0 })
			if err := flow.sink.failed(); err != nil {
				t.Fatalf("the stopped stream failed the call: %v", err)
			}
		})
	}
}

func TestOnlyQUICAndWebTransportConnectionsHaveMessageStreams(t *testing.T) {
	if uniStreamsOf(newFakeDatagramConn()) != nil {
		t.Fatal("a datagram connection double has unidirectional streams")
	}
}
