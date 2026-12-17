package trevrpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/quic-go/quic-go/quicvarint"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"trev.zip/llc/trevrpc/trevrpc-go/internal/zstd"
)

// streamTestMessages is how many messages the stream compression tests send:
// the first two go per message, the rest stream-compressed.
const streamTestMessages = 6

// streamCompressedRequests records what the last call of the StreamChat route
// saw: how many of its requests arrived stream-compressed.
var streamCompressedRequests atomic.Int64

// fieldCompressedRequests records the same call's requests that arrived
// field-compressed.
var fieldCompressedRequests atomic.Int64

func registerStreamCompressionService(server *Server) {
	both := RouteStreamCompression(StreamCompression{Requests: true, Responses: true})
	RegisterBidirectionalStreaming(server, testPath("StreamChat"), newStringValue, func(ctx context.Context, requests MessageStream[*wrapperspb.StringValue]) (MessageStream[*wrapperspb.StringValue], error) {
		return &countingRequests{ctx: ctx, inner: requests}, nil
	}, both)
	RegisterServerStreaming(server, testPath("StreamFeed"), newStringValue, func(context.Context, *wrapperspb.StringValue) (MessageStream[*wrapperspb.StringValue], error) {
		responses := make([]*wrapperspb.StringValue, streamTestMessages)
		for i := range responses {
			responses[i] = compressionSample(i)
		}
		return StreamOf(responses...), nil
	}, both)
	RegisterClientStreaming(server, testPath("StreamUpload"), newStringValue, joinUpload, both)
}

// joinUpload answers with the concatenation of the requests, and records how
// many arrived stream-compressed.
func joinUpload(ctx context.Context, requests MessageStream[*wrapperspb.StringValue]) (*wrapperspb.StringValue, error) {
	var joined strings.Builder
	for message, err := range Messages(requests) {
		if err != nil {
			return nil, err
		}
		joined.WriteString(message.GetValue())
	}
	info, _ := HandlerContextFromContext(ctx)
	streamCompressedRequests.Store(info.StreamCompressedRequests())
	fieldCompressedRequests.Store(info.FieldCompressedRequests())
	return wrapperspb.String(joined.String()), nil
}

// countingRequests echoes the requests of a call and records, at their end,
// how many arrived stream-compressed.
type countingRequests struct {
	ctx   context.Context
	inner MessageStream[*wrapperspb.StringValue]
}

func (s *countingRequests) Recv() (*wrapperspb.StringValue, error) {
	message, err := s.inner.Recv()
	if errors.Is(err, io.EOF) {
		info, _ := HandlerContextFromContext(s.ctx)
		streamCompressedRequests.Store(info.StreamCompressedRequests())
		fieldCompressedRequests.Store(info.FieldCompressedRequests())
	}
	return message, err
}

func (s *countingRequests) Close() error { return s.inner.Close() }

func TestStreamCompressionNegotiationGoldenVectors(t *testing.T) {
	vectors := loadZstdVectors(t)
	for _, test := range []struct {
		name string
		mode streamCompressionMode
	}{
		{"request.stream_compression", streamCompressionEnabled},
		{"request.optimistic_stream_compression", streamCompressionOptimistic},
	} {
		request := &wireRequest{Method: "/svc/m", StreamCompression: test.mode}
		frame, err := appendRequestFrame(nil, request, DefaultMaxFrameSize)
		if err != nil || !bytes.Equal(frame, vectors[test.name+".frame"]) {
			t.Fatalf("%s REQUEST frame = %x, %v; want %x", test.name, frame, err, vectors[test.name+".frame"])
		}
		var decoded wireRequest
		if err := decodeRequest(vectors[test.name+".payload"], &decoded); err != nil || decoded.StreamCompression != test.mode {
			t.Fatalf("decoded %s %+v, %v", test.name, decoded, err)
		}
		var reflected wireRequest
		if err := decodePayload(vectors[test.name+".payload"], &reflected); err != nil || reflected.StreamCompression != test.mode {
			t.Fatalf("reflected %s %+v, %v", test.name, reflected, err)
		}
	}
	frame, err := appendAnswerFrame(nil, &wireAnswer{StreamCompression: true}, DefaultMaxFrameSize)
	if err != nil || !bytes.Equal(frame, vectors["answer.stream_compression.frame"]) {
		t.Fatalf("ANSWER frame = %x, %v; want %x", frame, err, vectors["answer.stream_compression.frame"])
	}
	if answer, err := decodeAnswer(vectors["answer.stream_compression.payload"]); err != nil || !answer.StreamCompression {
		t.Fatalf("decoded answer %+v, %v", answer, err)
	}
}

// TestUnknownStreamCompressionIsInvalid checks that a stream_compression value
// beyond the defined ones fails the request.
func TestUnknownStreamCompressionIsInvalid(t *testing.T) {
	request := &wireRequest{Method: "/svc/m", StreamCompression: 3}
	if err := request.validateProtocol(); StatusFromError(err).Code != CodeInvalidArgument {
		t.Fatalf("validateProtocol = %v, want InvalidArgument", err)
	}
}

// streamFrame frames a ZSTD_STREAM_MESSAGE payload.
func streamFrame(payload []byte) []byte {
	return append(appendFrameHeader(nil, frameTypeZstdStreamMessage, len(payload)), payload...)
}

func TestFrameReaderDecompressesStreamVectors(t *testing.T) {
	vectors := loadZstdVectors(t)
	config := testCompressionConfig(t)
	read := func(payloads ...[]byte) ([][]byte, error) {
		var wire []byte
		for _, payload := range payloads {
			wire = append(wire, streamFrame(payload)...)
		}
		reader := newFrameReader(bytes.NewReader(wire), DefaultMaxFrameSize, -1)
		reader.stream = newStreamInflater(config, nil)
		defer reader.stream.close()
		var messages [][]byte
		for {
			next, err := reader.next()
			if errors.Is(err, io.EOF) {
				return messages, nil
			}
			if err != nil {
				return messages, err
			}
			if next.typ != frameTypeMessage {
				t.Fatalf("reader returned %s", next.typ)
			}
			messages = append(messages, next.payload)
		}
	}
	for _, name := range []string{"plain", "seeded", "reset", "empty"} {
		var payloads, want [][]byte
		for i := 0; ; i++ {
			payload, ok := vectors[fmt.Sprintf("stream.%s.%d.payload", name, i)]
			if !ok {
				break
			}
			payloads = append(payloads, payload)
			want = append(want, vectors[fmt.Sprintf("stream.%s.%d.message", name, i)])
		}
		got, err := read(payloads...)
		if err != nil || len(got) != len(want) {
			t.Fatalf("stream.%s: %d messages, %v", name, len(got), err)
		}
		for i := range want {
			if !bytes.Equal(got[i], want[i]) {
				t.Fatalf("stream.%s.%d = %x, want %x", name, i, got[i], want[i])
			}
		}
	}
	for name, payload := range vectors {
		if !strings.HasPrefix(name, "stream_bad.") {
			continue
		}
		if _, err := read(payload); !isFrameDecodeError(err) {
			t.Errorf("%s: err = %v, want a decode error", name, err)
		}
	}
	if _, err := read(vectors["stream_too_large.zeros.payload"]); !isFrameTooLarge(err) {
		t.Fatalf("too large: err = %v", err)
	}
	// A failed chunk ends the direction, valid ones after it included.
	if got, err := read(vectors["stream_bad.truncated.payload"], vectors["stream.plain.0.payload"]); len(got) != 0 || !isFrameDecodeError(err) {
		t.Fatalf("after a failure: %d messages, %v", len(got), err)
	}
}

func TestFrameReaderRejectsStreamMessagesUnlessEnabled(t *testing.T) {
	vectors := loadZstdVectors(t)
	reader := newFrameReader(bytes.NewReader(streamFrame(vectors["stream.plain.0.payload"])), DefaultMaxFrameSize, -1)
	if _, err := reader.next(); !isFrameDecodeError(err) {
		t.Fatalf("err = %v, want a decode error", err)
	}
}

func TestStreamInflaterChargesMessageSizes(t *testing.T) {
	vectors := loadZstdVectors(t)
	payload := vectors["stream.plain.0.payload"]
	size := len(vectors["stream.plain.0.message"])
	wire := streamFrame(payload)
	reader := newFrameReader(bytes.NewReader(wire), DefaultMaxFrameSize, size-1)
	reader.chargeMessages = true
	reader.stream = newStreamInflater(nil, nil)
	defer reader.stream.close()
	if _, err := reader.next(); err == nil || StatusFromError(err).Code != CodeResourceExhausted {
		t.Fatalf("err = %v, want the body limit", err)
	}
	// A message above the max frame size is refused before decompressing.
	reader = newFrameReader(bytes.NewReader(wire), size-1, -1)
	reader.stream = newStreamInflater(nil, nil)
	defer reader.stream.close()
	if _, err := reader.next(); !isFrameTooLarge(err) {
		t.Fatalf("err = %v, want too large", err)
	}
}

func TestDatagramsDropStreamMessages(t *testing.T) {
	vectors := loadZstdVectors(t)
	plain := append(appendFrameHeader(nil, frameTypeMessage, 2), "hi"...)
	if !walkDatagramFrames(plain, nil) {
		t.Fatal("plain datagram dropped")
	}
	if walkDatagramFrames(append(plain, vectors["zstd_stream_message.first.frame"]...), nil) {
		t.Fatal("datagram with a ZSTD_STREAM_MESSAGE accepted")
	}
}

// streamClientFor gives client a stream compression budget, records its
// streams, and returns the log.
func streamClientFor(client *streamClient, budget *streamBudget) (*sync.Mutex, *[]*recordedStream) {
	var mu sync.Mutex
	var log []*recordedStream
	client.opener = recordingOpener{inner: client.opener, mu: &mu, log: &log}
	client.streams = budget
	return &mu, &log
}

// exerciseStreamCalls runs a bidirectional call that waits for each echo, and
// a server-streaming call, over transport.
func exerciseStreamCalls(t *testing.T, transport Transport) {
	t.Helper()
	ctx := t.Context()
	chat, err := BidirectionalStreaming[*wrapperspb.StringValue](ctx, transport, testPath("StreamChat"), newStringValue, WithStreamCompression(StreamCompression{Requests: true, Responses: true}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = chat.Close() }()
	for i := range streamTestMessages {
		if err := chat.Send(compressionSample(i)); err != nil {
			t.Fatal(err)
		}
		// Waiting for the echo makes the ANSWER arrive before the
		// third request.
		got, err := chat.Recv()
		if err != nil || got.GetValue() != compressionSample(i).GetValue() {
			t.Fatalf("message %d = %q, %v", i, got.GetValue(), err)
		}
	}
	if err := chat.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := chat.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("end of chat: %v", err)
	}
	if got := streamCompressedRequests.Load(); got != streamTestMessages-streamCompressionStart+1 {
		t.Fatalf("server saw %d stream-compressed requests, want %d", got, streamTestMessages-streamCompressionStart+1)
	}

	feed, err := ServerStreaming(ctx, transport, testPath("StreamFeed"), compressionSample(0), newStringValue, WithStreamCompression(StreamCompression{Responses: true}))
	if err != nil {
		t.Fatal(err)
	}
	for i := range streamTestMessages {
		got, err := feed.Recv()
		if err != nil || got.GetValue() != compressionSample(i).GetValue() {
			t.Fatalf("feed message %d = %q, %v", i, got.GetValue(), err)
		}
	}
	if _, err := feed.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("end of feed: %v", err)
	}

	upload, err := ClientStreaming[*wrapperspb.StringValue](ctx, transport, testPath("StreamUpload"), newStringValue, WithStreamCompression(StreamCompression{Requests: true}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = upload.Close() }()
	// The upload compresses optimistically: it sends every request at once
	// without waiting for the server's answer.
	var want strings.Builder
	for i := range streamTestMessages {
		if err := upload.Send(compressionSample(i)); err != nil {
			t.Fatal(err)
		}
		want.WriteString(compressionSample(i).GetValue())
	}
	got, err := upload.CloseAndRecv()
	if err != nil || got.GetValue() != want.String() {
		t.Fatalf("upload = %q, %v", got.GetValue(), err)
	}
	if got := streamCompressedRequests.Load(); got != streamTestMessages-streamCompressionStart+1 {
		t.Fatalf("server saw %d stream-compressed uploads, want %d", got, streamTestMessages-streamCompressionStart+1)
	}
}

// streamedFrames is what a stream of streamTestMessages messages in one
// direction looks like: two per message, then the rest stream-compressed.
func streamedFrames(first string) string {
	frames := []string{first, "MESSAGE", "MESSAGE"}
	for range streamTestMessages - 2 {
		frames = append(frames, "ZSTD_STREAM_MESSAGE")
	}
	return strings.Join(frames, " ")
}

// checkStreamFrames checks the frames of the three calls exerciseStreamCalls
// made.
func checkStreamFrames(t *testing.T, mu *sync.Mutex, log *[]*recordedStream) {
	t.Helper()
	mu.Lock()
	defer mu.Unlock()
	if len(*log) != 3 {
		t.Fatalf("%d streams, want 3", len(*log))
	}
	sent, received := (*log)[0].frames(t)
	if want := "[" + streamedFrames("REQUEST") + "]"; fmt.Sprint(sent) != want {
		t.Fatalf("chat sent %v, want %s", sent, want)
	}
	if want := "[" + streamedFrames("ANSWER") + " STATUS]"; fmt.Sprint(received) != want {
		t.Fatalf("chat received %v, want %s", received, want)
	}
	sent, received = (*log)[1].frames(t)
	if fmt.Sprint(sent) != "[REQUEST MESSAGE]" {
		t.Fatalf("feed sent %v", sent)
	}
	// A server-streaming call has no request stream to answer for, so it
	// sends no ANSWER.
	if want := "[" + strings.TrimPrefix(streamedFrames(""), " ") + " STATUS]"; fmt.Sprint(received) != want {
		t.Fatalf("feed received %v, want %s", received, want)
	}
	sent, received = (*log)[2].frames(t)
	if want := "[" + streamedFrames("REQUEST") + "]"; fmt.Sprint(sent) != want {
		t.Fatalf("upload sent %v, want %s", sent, want)
	}
	if fmt.Sprint(received) != "[ANSWER MESSAGE STATUS]" {
		t.Fatalf("upload received %v", received)
	}
}

// waitForEmptyBudget waits until every reservation of budget was returned,
// which happens as the calls finish on both sides.
func waitForEmptyBudget(t *testing.T, name string, budget *streamBudget) {
	t.Helper()
	if !waitUntil(func() bool { return budget.used.Load() == 0 }) {
		t.Fatalf("%s budget still holds %d bytes", name, budget.used.Load())
	}
}

// TestStreamCompressionOverEveryTransport runs stream-compressed calls over
// each transport the server serves, checking which frames crossed the wire
// and that every context's memory is returned afterwards.
func TestStreamCompressionOverEveryTransport(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerStreamCompressionService)
	for _, transport := range testTransports {
		t.Run(transport.name, func(t *testing.T) {
			dialed := transport.dial(t, pki, listener)
			// A native transport's stream client comes from its channel,
			// with the channel's budget; a test-only client gets a budget of
			// its own.
			var client *streamClient
			var budget *streamBudget
			if channel, ok := dialed.(*Channel); ok {
				generation, err := channel.callGeneration(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				client = generation.(*streamGeneration).client
				budget = client.streams
			} else {
				client = dialed.(*streamClient)
				budget = newStreamBudget(0, defaultClientStreamCompressionMemory, nil)
			}
			// The frames are zstd's alone; field compression has its own tests.
			budget.fields = false
			mu, log := streamClientFor(client, budget)
			exerciseStreamCalls(t, dialed)
			checkStreamFrames(t, mu, log)
			waitForEmptyBudget(t, "client", budget)
			waitForEmptyBudget(t, "server", listener.server.freeze().streams)
		})
	}
}

// TestStreamCompressionStartsFromDictionaries checks that a stream starts
// from the dictionary negotiated for its message type, on both sides.
func TestStreamCompressionStartsFromDictionaries(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, func(options *ServerOptions) { options.Compression = testCompression(t) }, registerStreamCompressionService)
	channel, err := testDial(t.Context(), listener.Addr().String(), DialOptions{TLSConfig: pki.client, Compression: testCompression(t), Transport: TransportQUICOnly, DisableFieldCompression: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = channel.Close() })
	generation, err := channel.callGeneration(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	client := generation.(*streamGeneration).client
	mu, log := streamClientFor(client, client.streams)
	// A first call learns the shared set from its ANSWER, so the chat's
	// requests use it.
	feed, err := ServerStreaming(t.Context(), channel, testPath("StreamFeed"), compressionSample(0), newStringValue)
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range Messages(feed) {
		if err != nil {
			t.Fatal(err)
		}
	}
	exerciseStreamCalls(t, channel)

	mu.Lock()
	defer mu.Unlock()
	if len(*log) != 4 {
		t.Fatalf("%d streams, want 4", len(*log))
	}
	sent := parseRawFrames(t, (*log)[1].sent.Bytes())
	received := parseRawFrames(t, (*log)[1].received.Bytes())
	for direction, frames := range map[string][]rawFrame{"requests": sent, "responses": received} {
		var types []frameType
		var first []byte
		for _, f := range frames {
			types = append(types, f.typ)
			if f.typ == frameTypeZstdStreamMessage && first == nil {
				first = f.payload
			}
		}
		if !strings.Contains(fmt.Sprint(types), "ZSTD_MESSAGE ZSTD_MESSAGE ZSTD_STREAM_MESSAGE") {
			t.Fatalf("%s: frames %v", direction, types)
		}
		// The first chunk starts a frame that names dictionary 1.
		_, n, err := quicvarint.Parse(first)
		if err != nil {
			t.Fatal(err)
		}
		info, err := zstd.ParseStreamChunk(first[n:], true, zstd.StreamWindowLog)
		if err != nil || info.DictID != 1 {
			t.Fatalf("%s: first chunk %+v, %v", direction, info, err)
		}
	}
}

// TestStreamCompressionWithinBudget checks that calls beyond the budget, and
// on a peer that turned stream compression off, compress per message only.
func TestStreamCompressionWithinBudget(t *testing.T) {
	pki := newTestPKI(t)
	for _, test := range []struct {
		name   string
		server int64
		client int64
	}{
		{"server budget too small", 1, 0},
		{"server off", -1, 0},
		{"client budget too small", 0, 1},
		{"client off", 0, -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			listener := startTestListenerWith(t, pki, func(options *ServerOptions) { options.StreamCompressionMemory = test.server }, registerStreamCompressionService)
			channel, err := testDial(t.Context(), listener.Addr().String(), DialOptions{TLSConfig: pki.client, Transport: TransportQUICOnly, StreamCompressionMemory: test.client})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = channel.Close() })
			generation, err := channel.callGeneration(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			client := generation.(*streamGeneration).client
			var mu sync.Mutex
			var log []*recordedStream
			client.opener = recordingOpener{inner: client.opener, mu: &mu, log: &log}
			chat, err := BidirectionalStreaming[*wrapperspb.StringValue](t.Context(), channel, testPath("StreamChat"), newStringValue, WithStreamCompression(StreamCompression{Requests: true, Responses: true}))
			if err != nil {
				t.Fatal(err)
			}
			for i := range streamTestMessages {
				if err := chat.Send(compressionSample(i)); err != nil {
					t.Fatal(err)
				}
				if _, err := chat.Recv(); err != nil {
					t.Fatal(err)
				}
			}
			_ = chat.CloseSend()
			if _, err := chat.Recv(); !errors.Is(err, io.EOF) {
				t.Fatalf("end of chat: %v", err)
			}
			mu.Lock()
			defer mu.Unlock()
			sent, received := log[0].frames(t)
			if strings.Contains(fmt.Sprint(sent, received), "ZSTD_STREAM_MESSAGE") {
				t.Fatalf("sent %v, received %v", sent, received)
			}
			if budget := client.streams; budget != nil {
				waitForEmptyBudget(t, "client", budget)
			}
			if budget := listener.server.freeze().streams; budget != nil {
				waitForEmptyBudget(t, "server", budget)
			}
		})
	}
}

func TestNegotiateStreamsFollowsTheRoute(t *testing.T) {
	server := NewServer()
	echo := func(_ context.Context, requests MessageStream[*wrapperspb.StringValue]) (MessageStream[*wrapperspb.StringValue], error) {
		return requests, nil
	}
	RegisterBidirectionalStreaming(server, testPath("Both"), newStringValue, echo, RouteStreamCompression(StreamCompression{Requests: true, Responses: true}))
	RegisterBidirectionalStreaming(server, testPath("Requests"), newStringValue, echo, RouteStreamCompression(StreamCompression{Requests: true}))
	RegisterBidirectionalStreaming(server, testPath("Unreliable"), newStringValue, echo,
		RouteStreamCompression(StreamCompression{Requests: true, Responses: true}), RouteDelivery(MethodDelivery{Requests: DeliveryUnreliable, Responses: DeliveryUnreliable}))
	RegisterBidirectionalStreaming(server, testPath("Droppable"), newStringValue, echo,
		RouteStreamCompression(StreamCompression{Requests: true, Responses: true}), RouteDelivery(MethodDelivery{Requests: DeliveryDroppable, Responses: DeliveryDroppable}))
	RegisterBidirectionalStreaming(server, testPath("DroppableResponses"), newStringValue, echo,
		RouteStreamCompression(StreamCompression{Requests: true, Responses: true}), RouteDelivery(MethodDelivery{Responses: DeliveryDroppable}))
	RegisterBidirectionalStreaming(server, testPath("Plain"), newStringValue, echo)
	runtime := server.freeze()
	enabled, optimistic := streamCompressionEnabled, streamCompressionOptimistic
	for _, test := range []struct {
		method                       string
		offer                        streamCompressionMode
		answers, compresses, refuses bool
	}{
		{"Both", enabled, true, true, false},
		{"Both", streamCompressionNone, false, false, false},
		{"Requests", enabled, true, false, false},
		{"Unreliable", enabled, false, false, false},
		{"Droppable", enabled, false, false, false},
		// Only the droppable direction is left out.
		{"DroppableResponses", enabled, true, false, false},
		{"Plain", enabled, false, false, false},
		{"Missing", enabled, false, false, false},
		// An optimistic call is answered or refused, never left waiting.
		{"Both", optimistic, true, true, false},
		{"Requests", optimistic, true, false, false},
		{"Unreliable", optimistic, false, false, true},
		{"Droppable", optimistic, false, false, true},
		{"Plain", optimistic, false, false, true},
		// An unknown route fails as one.
		{"Missing", optimistic, false, false, false},
	} {
		request := requestFor(test.method, RPCKindBidirectionalStreaming)
		request.StreamCompression = test.offer
		streams, refused := runtime.negotiateStreams(request)
		if (streams.requestInflater() != nil) != test.answers || streams.decodesRequests() != test.answers || (streams.responseCompressor() != nil) != test.compresses || refused != test.refuses {
			t.Errorf("%s with %+v: %+v, refused %v", test.method, test.offer, streams, refused)
		}
		streams.close()
	}
	if used := runtime.streams.used.Load(); used != 0 {
		t.Fatalf("budget holds %d bytes after the calls", used)
	}
}

func TestStreamCompressorStartsAtTheThirdMessage(t *testing.T) {
	budget := newStreamBudget(0, defaultClientStreamCompressionMemory, nil)
	compressor := newStreamCompressor(budget, nil)
	defer compressor.close()
	var types []frameType
	for i := range 5 {
		if i == 3 {
			// Enabled late, it starts with the next message.
			compressor.enable()
		}
		encoded, err := compressor.encode(compressionSample(i))
		if err != nil {
			t.Fatal(err)
		}
		types = append(types, parseRawFrames(t, encoded.frame)[0].typ)
		if encoded.size != len(compressionSample(i).GetValue())+2 {
			t.Fatalf("message %d size %d", i, encoded.size)
		}
	}
	if fmt.Sprint(types) != "[MESSAGE MESSAGE MESSAGE ZSTD_STREAM_MESSAGE ZSTD_STREAM_MESSAGE]" {
		t.Fatalf("frames %v", types)
	}
	if budget.used.Load() != budget.encoderCost {
		t.Fatalf("budget holds %d, want one encoder", budget.used.Load())
	}
	compressor.close()
	if budget.used.Load() != 0 {
		t.Fatalf("budget holds %d after close", budget.used.Load())
	}
}

// pipedRPCStream is an RPC stream the test writes the request side of while
// the server runs, and whose output can be read meanwhile.
type pipedRPCStream struct {
	lockedRPCStream
	pipe *io.PipeReader
}

func (s *pipedRPCStream) Read(data []byte) (int, error) { return s.pipe.Read(data) }

func (s *pipedRPCStream) Close() error { return s.pipe.Close() }

// TestAnswerAtDispatch checks that a call to a route whose requests may be
// stream-compressed gets the ANSWER to its offer before the handler runs, and
// that the handler still sets response headers, as on every other route.
func TestAnswerAtDispatch(t *testing.T) {
	server := NewServer()
	headerErrs := make(chan error, 1)
	upload := func(ctx context.Context, requests MessageStream[*wrapperspb.StringValue]) (*wrapperspb.StringValue, error) {
		headerErrs <- SetResponseHeader(ctx, testHeaderKey, []byte("v"))
		return joinUpload(ctx, requests)
	}
	requestsOnly := RouteStreamCompression(StreamCompression{Requests: true})
	RegisterClientStreaming(server, testPath("Upload"), newStringValue, upload, requestsOnly)
	RegisterClientStreaming(server, testPath("Plain"), newStringValue, upload)
	RegisterClientStreaming(server, testPath("Unreliable"), newStringValue, upload, requestsOnly, RouteDelivery(MethodDelivery{Requests: DeliveryUnreliable}))
	RegisterClientStreaming(server, testPath("Droppable"), newStringValue, upload, requestsOnly, RouteDelivery(MethodDelivery{Requests: DeliveryDroppable}))
	RegisterClientStreaming(server, testPath("ResponsesOnly"), newStringValue, upload, RouteStreamCompression(StreamCompression{Responses: true}))
	for _, test := range []struct {
		method     string
		offer      bool
		dispatched bool
	}{
		{"Upload", true, true},
		{"Upload", false, true},
		{"Plain", true, false},
		{"Unreliable", true, false},
		{"Droppable", true, false},
		{"ResponsesOnly", true, false},
	} {
		t.Run(fmt.Sprintf("%s offer=%v", test.method, test.offer), func(t *testing.T) {
			request := requestFor(test.method, RPCKindClientStreaming)
			if test.offer {
				request.StreamCompression = streamCompressionEnabled
			}
			frame, err := appendRequestFrame(nil, request, DefaultMaxFrameSize)
			if err != nil {
				t.Fatal(err)
			}
			pipe, client := io.Pipe()
			stream := &pipedRPCStream{pipe: pipe}
			done := make(chan struct{})
			go func() {
				handleRPCStream(context.Background(), nil, server, stream, nil, nil)
				close(done)
			}()
			if _, err := client.Write(frame); err != nil {
				t.Fatal(err)
			}

			// The handler runs before any request message was sent.
			if err := <-headerErrs; err != nil {
				t.Fatalf("SetResponseHeader = %v", err)
			}
			early := parseRawFrames(t, stream.snapshot())
			answered := test.dispatched && test.offer
			if answered {
				if len(early) != 1 || early[0].typ != frameTypeAnswer {
					t.Fatalf("written before the requests: %v", early)
				}
				if answer, err := decodeAnswer(early[0].payload); err != nil || !answer.StreamCompression {
					t.Fatalf("ANSWER = %+v, %v", answer, err)
				}
			} else if len(early) != 0 {
				t.Fatalf("written before the requests: %v", early)
			}

			for _, value := range []string{"a", "b"} {
				body, err := proto.Marshal(wrapperspb.String(value))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := client.Write(rawMessage(body).frame); err != nil {
					t.Fatal(err)
				}
			}
			_ = client.Close()
			<-done
			frames := readTestFrames(t, stream.snapshot(), DefaultMaxFrameSize)
			if answered {
				frames = frames[1:]
			}
			if len(frames) != 3 || frames[0].Kind != frameTypeHeaders || frames[1].Kind != frameTypeMessage || frames[2].Kind != frameTypeStatus || CodeFromUint32(frames[2].Status) != CodeOK {
				t.Fatalf("frames = %#v, want HEADERS, MESSAGE, STATUS(OK)", frames)
			}
			requireHeaders(t, "headers", frames[0].Headers, testHeaderKey, "v")
		})
	}
}

// TestPrepareStreamsLeavesOutDroppableAndUnreliableDirections checks that a
// client offers stream compression only for the directions that are reliable:
// the messages of the others may leave the call's stream.
func TestPrepareStreamsLeavesOutDroppableAndUnreliableDirections(t *testing.T) {
	for _, test := range []struct {
		name                        string
		delivery                    MethodDelivery
		offers, requests, responses bool
	}{
		{"reliable", MethodDelivery{}, true, true, true},
		{"droppable requests", MethodDelivery{Requests: DeliveryDroppable}, true, false, true},
		{"droppable responses", MethodDelivery{Responses: DeliveryDroppable}, true, true, false},
		{"unreliable requests", MethodDelivery{Requests: DeliveryUnreliable}, true, false, true},
		{"unreliable responses", MethodDelivery{Responses: DeliveryUnreliable}, true, true, false},
		{"droppable both", MethodDelivery{Requests: DeliveryDroppable, Responses: DeliveryDroppable}, false, false, false},
		{"unreliable both", MethodDelivery{Requests: DeliveryUnreliable, Responses: DeliveryUnreliable}, false, false, false},
		{"droppable and unreliable", MethodDelivery{Requests: DeliveryDroppable, Responses: DeliveryUnreliable}, false, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := &streamClient{streams: newStreamBudget(0, defaultClientStreamCompressionMemory, nil)}
			request := requestFor("Chat", RPCKindBidirectionalStreaming)
			request.streamCompression = StreamCompression{Requests: true, Responses: true}
			request.delivery = test.delivery
			streams := client.prepareStreams(request, nil)
			defer streams.close()
			if offered := request.StreamCompression != streamCompressionNone; offered != test.offers {
				t.Fatalf("offered = %v (%v), want %v", offered, request.StreamCompression, test.offers)
			}
			if (streams.requestCompressor() != nil) != test.requests || (streams.responseInflater() != nil) != test.responses {
				t.Fatalf("requests compressed = %v, responses inflated = %v; want %v and %v", streams.requestCompressor() != nil, streams.responseInflater() != nil, test.requests, test.responses)
			}
		})
	}
}
