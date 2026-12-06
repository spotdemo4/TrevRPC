package trevrpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"
)

// arrivalGap is the pause between the parts of a message in these tests. The
// tests check only that a timing spans at least the pause, which holds however
// slowly the machine runs.
const arrivalGap = 30 * time.Millisecond

// pacedPart is bytes a pacedReader returns once it waited after.
type pacedPart struct {
	data  []byte
	after time.Duration
}

// pacedReader returns its parts in order, pausing before each one as it says,
// and no more of a part per read than the read asks for, without pausing again
// inside a part.
type pacedReader struct {
	parts []pacedPart
	// started says the pause before parts[0] is over.
	started bool
}

func (r *pacedReader) Read(p []byte) (int, error) {
	for len(r.parts) > 0 && len(r.parts[0].data) == 0 {
		r.parts, r.started = r.parts[1:], false
	}
	if len(r.parts) == 0 {
		return 0, io.EOF
	}
	part := &r.parts[0]
	if !r.started {
		time.Sleep(part.after)
		r.started = true
	}
	n := copy(p, part.data)
	part.data = part.data[n:]
	return n, nil
}

// split returns parts that hand out data in pieces cut at cuts, each piece
// after an arrivalGap but the first.
func split(data []byte, cuts ...int) []pacedPart {
	var parts []pacedPart
	start := 0
	for i, cut := range append(cuts, len(data)) {
		part := pacedPart{data: data[start:cut]}
		if i > 0 {
			part.after = arrivalGap
		}
		parts = append(parts, part)
		start = cut
	}
	return parts
}

// timedFrameReader returns a reader of the response frames in parts that
// records their arrivals, as a client's does.
func timedFrameReader(parts []pacedPart) *frameReader {
	return newResponseFrameReader(&pacedReader{parts: parts}, DefaultMaxFrameSize, nil, nil, true)
}

// sizedMessageFrame is the MESSAGE frame of a size-byte message.
func sizedMessageFrame(size int) []byte {
	return rawMessage(bytes.Repeat([]byte{'m'}, size)).frame
}

// nextTimed reads the next frame, which must be a MESSAGE, and returns its
// timing.
func nextTimed(t *testing.T, reader *frameReader) MessageTiming {
	t.Helper()
	next, err := reader.next()
	if err != nil || next.typ != frameTypeMessage {
		t.Fatalf("next() = %v, %v; want a MESSAGE", next.typ, err)
	}
	return reader.lastArrival().timing()
}

func checkTiming(t *testing.T, got MessageTiming, wireSize, laterBytes int, apart bool) {
	t.Helper()
	if got.WireSize != wireSize || got.LaterBytes != laterBytes {
		t.Fatalf("WireSize, LaterBytes = %d, %d; want %d, %d", got.WireSize, got.LaterBytes, wireSize, laterBytes)
	}
	took := got.LastByteAt.Sub(got.FirstByteAt)
	switch {
	case got.FirstByteAt.IsZero():
		t.Fatal("no times recorded")
	case apart && took < arrivalGap:
		t.Fatalf("the message took %v to arrive; want at least the %v between its parts", took, arrivalGap)
	case !apart && took != 0:
		t.Fatalf("the message took %v to arrive; want 0, it came in one read", took)
	}
}

func TestAMessageWrittenInTwoPartsReportsThePauseBetweenThem(t *testing.T) {
	frame := sizedMessageFrame(100)
	reader := timedFrameReader(split(frame, 10))
	checkTiming(t, nextTimed(t, reader), len(frame), len(frame)-10, true)
}

func TestAMessageThatCameInOneReadHasNoLaterBytes(t *testing.T) {
	first, second := sizedMessageFrame(20), sizedMessageFrame(30)
	// Both frames come in one read, the second one's first byte included,
	// and the rest of the second after a pause.
	data := concat(first, second)
	reader := timedFrameReader(split(data, len(first)+1))
	checkTiming(t, nextTimed(t, reader), len(first), 0, false)
	// The second frame started in the read that brought the first.
	checkTiming(t, nextTimed(t, reader), len(second), len(second)-1, true)
}

func TestALargeMessageCountsEveryReadAfterItsFirst(t *testing.T) {
	// Past the read-ahead buffer, the payload is read straight into the
	// message, in several reads.
	frame := sizedMessageFrame(3 * frameReadAhead)
	reader := timedFrameReader(split(frame, 5, frameReadAhead, 2*frameReadAhead))
	checkTiming(t, nextTimed(t, reader), len(frame), len(frame)-5, true)
}

func TestTheTimingOfAMessageLeavesOutTheFramesBeforeIt(t *testing.T) {
	grease := greaseFrame(0x21, 8)
	frame := sizedMessageFrame(40)
	headers := headersBytes(t, Metadata{"x-h": []byte("1")})
	// The unknown frame and the headers come first, then the message after
	// a pause, all in one read: its time starts at that read, not before.
	reader := timedFrameReader(split(concat(grease, headers, frame), len(grease)+len(headers)))
	if next, err := reader.next(); err != nil || next.typ != frameTypeHeaders {
		t.Fatalf("next() = %v, %v; want HEADERS", next.typ, err)
	}
	checkTiming(t, nextTimed(t, reader), len(frame), 0, false)
}

func TestACompressedMessageCountsItsCompressedSize(t *testing.T) {
	vectors := loadZstdVectors(t)
	frame := vectors["zstd_message.small.frame"]
	reader := timedFrameReader(split(frame, 3))
	reader.inflate = testCompressionConfig(t)
	checkTiming(t, nextTimed(t, reader), len(frame), len(frame)-3, true)
}

func TestCallsWithoutMessageTimingReportNone(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, func(server *Server) {
		registerMessageStreamService(server)
		registerDatagramService(server)
	})
	channel, _ := dialDatagramChannel(t, pki, listener)

	// Messages on message streams and in datagrams are stamped either way,
	// and the call hands out none of it.
	for _, path := range []struct {
		method  string
		options []CallOption
	}{
		{method: droppableBurstPath},
		{method: droppableBurstPath, options: []CallOption{WithDelivery(MethodDelivery{Responses: DeliveryDroppable})}},
		{method: datagramBurstPath, options: []CallOption{WithDelivery(MethodDelivery{Responses: DeliveryUnreliable})}},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
		call, err := ServerStreaming[*testMessage, *testMessage](ctx, channel, path.method, &testMessage{}, newTestMessage, path.options...)
		if err != nil {
			t.Fatal(err)
		}
		for {
			message, timing, err := call.RecvTimed()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if timing != (MessageTiming{}) {
				t.Fatalf("message %q has timing %+v on a call without WithMessageTiming; want none", message.Value, timing)
			}
		}
		_ = call.Close()
		cancel()
	}
}

func TestReadersThatDoNotRecordArrivalsReportNone(t *testing.T) {
	reader := newFrameReader(bytes.NewReader(sizedMessageFrame(10)), DefaultMaxFrameSize, -1)
	if _, err := reader.next(); err != nil {
		t.Fatal(err)
	}
	if got := reader.lastArrival().timing(); got != (MessageTiming{}) {
		t.Fatalf("timing = %+v, want none", got)
	}
}

// pacedTestStream is the stream of a call whose response arrives in parts.
type pacedTestStream struct {
	*unaryTransportTestStream
	response *pacedReader
}

func (s *pacedTestStream) Read(p []byte) (int, error) {
	if n, err := s.response.Read(p); !errors.Is(err, io.EOF) {
		return n, err
	}
	return s.unaryTransportTestStream.Read(p)
}

type pacedTestOpener struct{ stream *pacedTestStream }

func (o pacedTestOpener) openStream(context.Context) (clientStream, error) { return o.stream, nil }

func TestRecvTimedReportsHowEachMessageOfAServerStreamArrived(t *testing.T) {
	one, err := encodeMessage(&testMessage{Value: "one"})
	if err != nil {
		t.Fatal(err)
	}
	two, err := encodeMessage(&testMessage{Value: "two"})
	if err != nil {
		t.Fatal(err)
	}
	headers := headersBytes(t, Metadata{"x-h": []byte("1")})
	// The second message is written in two parts with a pause between them.
	cut := len(headers) + len(one.frame) + 2
	response := concat(headers, one.frame, two.frame, statusBytes(t, OK()))
	stream := &pacedTestStream{unaryTransportTestStream: newUnaryTransportTestStream(nil), response: &pacedReader{parts: split(response, cut)}}
	close(stream.eof)
	client := newStreamClient(pacedTestOpener{stream: stream}, DefaultMaxFrameSize)
	call, err := ServerStreaming(context.Background(), client, "/service/method", &testMessage{}, newTestMessage, WithMessageTiming())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = call.Close() }()

	// Headers reads the first message ahead, and keeps its timing for RecvTimed.
	if _, err := call.Headers(); err != nil {
		t.Fatal(err)
	}
	message, timing, err := call.RecvTimed()
	if err != nil || message.Value != "one" {
		t.Fatalf("RecvTimed() = %v, %v", message, err)
	}
	checkTiming(t, timing, len(one.frame), 0, false)
	message, timing, err = call.RecvTimed()
	if err != nil || message.Value != "two" {
		t.Fatalf("RecvTimed() = %v, %v", message, err)
	}
	checkTiming(t, timing, len(two.frame), len(two.frame)-2, true)
	if _, timing, err := call.RecvTimed(); !errors.Is(err, io.EOF) || timing != (MessageTiming{}) {
		t.Fatalf("RecvTimed() at the end = %+v, %v; want no timing and io.EOF", timing, err)
	}
}

// takeEntry waits for the sink's next message and returns it with its arrival.
func takeEntry(t *testing.T, sink *datagramSink) sinkEntry {
	t.Helper()
	deadline := time.After(testTimeout)
	for {
		if entry, ok := sink.popEntry(); ok {
			return entry
		}
		select {
		case <-sink.wake:
		case <-deadline:
			t.Fatal("no message arrived")
		}
	}
}

func TestAMessageStreamWrittenInTwoPartsReportsThePauseBetweenThem(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, false, uni)
	flow := receivingFlow(t, mux, 5, nil)

	prefix := appendMessageStreamPrefix(nil, 5)
	frame := sizedMessageFrame(50)
	uni.deliverReader(&pacedReader{parts: split(concat(prefix, frame), len(prefix)+4)})
	entry := takeEntry(t, flow.sink)
	// The prefix of the stream is not part of the message's frame.
	checkTiming(t, entry.arrival.timing(), len(frame), len(frame)-4, true)
}

func TestTheMessagesOfADatagramArriveAtOnce(t *testing.T) {
	conn := newFakeDatagramConn()
	mux := newClientMux(conn)
	t.Cleanup(mux.close)
	flow, err := mux.register(7, true, 1024, nil)
	if err != nil {
		t.Fatal(err)
	}
	first, second := rawMessage([]byte("first")).frame, rawMessage([]byte("second message")).frame
	at := arrivalNow()
	mux.dispatch(appendDatagram(nil, 7, [][]byte{[]byte("first"), []byte("second message")}))
	for _, frame := range [][]byte{first, second} {
		entry := takeEntry(t, flow.sink)
		got := entry.arrival.timing()
		checkTiming(t, got, len(frame), 0, false)
		if got.FirstByteAt.Before(arrivalEpoch.Add(time.Duration(at))) {
			t.Fatalf("the datagram arrived at %v, before it was dispatched", got.FirstByteAt)
		}
	}
}

// TestRecvTimedTimesMessagesOnEveryPathOverQUIC runs bursts whose messages
// arrive on the call's stream, on message streams and in datagrams, and checks
// that each one has a timing.
func TestRecvTimedTimesMessagesOnEveryPathOverQUIC(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, func(server *Server) {
		registerMessageStreamService(server)
		registerDatagramService(server)
	})
	channel, _ := dialDatagramChannel(t, pki, listener)

	for _, path := range []struct {
		name, method string
		options      []CallOption
		datagrams    bool
	}{
		{name: "the call's stream", method: droppableBurstPath},
		{name: "message streams", method: droppableBurstPath, options: []CallOption{WithDelivery(MethodDelivery{Responses: DeliveryDroppable})}},
		{name: "datagrams", method: datagramBurstPath, options: []CallOption{WithDelivery(MethodDelivery{Responses: DeliveryUnreliable})}, datagrams: true},
	} {
		t.Run(path.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
			defer cancel()
			call, err := ServerStreaming[*testMessage, *testMessage](ctx, channel, path.method, &testMessage{}, newTestMessage, append(path.options, WithMessageTiming())...)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = call.Close() }()
			received := 0
			for {
				message, timing, err := call.RecvTimed()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				received++
				encoded, err := encodeMessage(message)
				if err != nil {
					t.Fatal(err)
				}
				if timing.WireSize != len(encoded.frame) || timing.FirstByteAt.IsZero() || timing.LastByteAt.Before(timing.FirstByteAt) || timing.LaterBytes >= timing.WireSize {
					t.Fatalf("message %q has timing %+v; want the %d bytes of its frame", message.Value, timing, len(encoded.frame))
				}
				if path.datagrams && (timing.LastByteAt != timing.FirstByteAt || timing.LaterBytes != 0) {
					t.Fatalf("datagram message %q has timing %+v; want it to arrive at once", message.Value, timing)
				}
			}
			if received == 0 {
				t.Fatal("no message arrived")
			}
		})
	}
}

func TestOnlyCallsWithStreamedResponsesRecordArrivals(t *testing.T) {
	config := applyCallOptions([]CallOption{WithMessageTiming()})
	for kind, want := range map[RPCKind]bool{
		RPCKindUnary:                  false,
		RPCKindClientStreaming:        false,
		RPCKindServerStreaming:        true,
		RPCKindBidirectionalStreaming: true,
	} {
		request, err := prepareClientRequest("/service/method", kind, config, clientDeadline{}, time.Now)
		if err != nil {
			t.Fatal(err)
		}
		if request.timeMessages != want {
			t.Errorf("a %v call records arrivals: %t, want %t; only calls with RecvTimed should", kind, request.timeMessages, want)
		}
	}
}
