package trevrpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type unaryTestOpener struct {
	stream *unaryTransportTestStream
}

func (o unaryTestOpener) openStream(context.Context) (clientStream, error) {
	return o.stream, nil
}

type unaryTransportTestStream struct {
	response      bytes.Reader
	written       bytes.Buffer
	eof           chan struct{}
	cancelled     chan struct{}
	waitingForEOF chan struct{}
	waitOnce      sync.Once
	cancelOnce    sync.Once
	cancelReads   atomic.Int32
	cancelWrites  atomic.Int32
	writes        atomic.Int32
	sendClosed    atomic.Bool
}

func newUnaryTransportTestStream(response []byte) *unaryTransportTestStream {
	stream := &unaryTransportTestStream{
		eof:           make(chan struct{}),
		cancelled:     make(chan struct{}),
		waitingForEOF: make(chan struct{}),
	}
	stream.response.Reset(response)
	return stream
}

func (s *unaryTransportTestStream) Read(data []byte) (int, error) {
	if s.response.Len() != 0 {
		return s.response.Read(data)
	}
	s.waitOnce.Do(func() { close(s.waitingForEOF) })
	select {
	case <-s.eof:
		return 0, io.EOF
	case <-s.cancelled:
		return 0, context.Canceled
	}
}

func (s *unaryTransportTestStream) Write(data []byte) (int, error) {
	s.writes.Add(1)
	return s.written.Write(data)
}

func (s *unaryTransportTestStream) Close() error {
	s.sendClosed.Store(true)
	return nil
}

func (s *unaryTransportTestStream) SetReadDeadline(time.Time) error { return nil }

func (s *unaryTransportTestStream) cancelRead() {
	s.cancelReads.Add(1)
	s.cancelOnce.Do(func() { close(s.cancelled) })
}

func (s *unaryTransportTestStream) cancelWrite() {
	s.cancelWrites.Add(1)
}

// encodeUnaryTestResponse is the response of a unary call: a MESSAGE and an OK STATUS.
func encodeUnaryTestResponse(t *testing.T) []byte {
	t.Helper()
	message, err := encodeMessage(&testMessage{Value: "response"})
	if err != nil {
		t.Fatalf("encodeMessage() error = %v", err)
	}
	data := append([]byte(nil), message.frame...)
	data, err = appendStatusFrame(data, OK(), DefaultMaxFrameSize)
	if err != nil {
		t.Fatalf("appendStatusFrame() error = %v", err)
	}
	return data
}

func callUnaryTestClient(
	ctx context.Context,
	stream *unaryTransportTestStream,
) (*testMessage, error) {
	client := newStreamClient(unaryTestOpener{stream: stream}, DefaultMaxFrameSize)
	return Unary(ctx, client, "/service/method", &testMessage{Value: "request"}, func() *testMessage { return &testMessage{} })
}

func TestTransportUnaryWaitsForCleanPeerEOF(t *testing.T) {
	stream := newUnaryTransportTestStream(encodeUnaryTestResponse(t))
	result := make(chan struct {
		response *testMessage
		err      error
	}, 1)
	go func() {
		response, err := callUnaryTestClient(context.Background(), stream)
		result <- struct {
			response *testMessage
			err      error
		}{response: response, err: err}
	}()

	select {
	case <-stream.waitingForEOF:
	case <-time.After(time.Second):
		t.Fatal("Unary() did not reach peer EOF wait")
	}
	select {
	case completed := <-result:
		t.Fatalf("Unary() returned before peer EOF: %#v", completed)
	default:
	}

	close(stream.eof)
	select {
	case completed := <-result:
		if completed.err != nil {
			t.Fatalf("Unary() error = %v", completed.err)
		}
		if completed.response.Value != "response" {
			t.Fatalf("Unary() response = %q", completed.response.Value)
		}
	case <-time.After(time.Second):
		t.Fatal("Unary() did not return after peer EOF")
	}
	if got := stream.cancelReads.Load(); got != 0 {
		t.Fatalf("CancelRead() calls = %d, want 0", got)
	}
	if !stream.sendClosed.Load() {
		t.Fatal("Unary() did not gracefully close the send direction")
	}
}

func TestTransportUnarySendsRequestAndMessageInOneWrite(t *testing.T) {
	stream := newUnaryTransportTestStream(encodeUnaryTestResponse(t))
	close(stream.eof)

	if _, err := callUnaryTestClient(context.Background(), stream); err != nil {
		t.Fatalf("Unary() error = %v", err)
	}
	if got := stream.writes.Load(); got != 1 {
		t.Fatalf("writes = %d, want one for REQUEST and MESSAGE together", got)
	}
	frames := readTestFrames(t, stream.written.Bytes(), DefaultMaxFrameSize)
	if len(frames) != 2 || frames[0].Kind != frameTypeRequest || frames[1].Kind != frameTypeMessage {
		t.Fatalf("request frames = %#v, want REQUEST then MESSAGE", frames)
	}
}

func TestTransportUnaryRejectsKnownFrameAfterStatus(t *testing.T) {
	response := append(encodeUnaryTestResponse(t), rawMessage([]byte("extra")).frame...)
	stream := newUnaryTransportTestStream(response)
	close(stream.eof)

	actual, err := callUnaryTestClient(context.Background(), stream)
	if actual != nil {
		t.Fatalf("Unary() response = %#v, want nil", actual)
	}
	if reason, _ := responseStreamFailureReason(err); reason != "trailing_frame" || StatusFromError(err).Code != CodeInternal {
		t.Fatalf("Unary() error = %v (reason %q), want Internal trailing_frame", err, reason)
	}
	if got := stream.cancelReads.Load(); got != 1 {
		t.Fatalf("CancelRead() calls = %d, want 1", got)
	}
}

func TestTransportUnarySkipsUnknownFramesAnywhere(t *testing.T) {
	grease := []byte{0x21, 0x03, 0xaa, 0xbb, 0xcc}
	message, err := encodeMessage(&testMessage{Value: "response"})
	if err != nil {
		t.Fatal(err)
	}
	var response []byte
	response = append(response, grease...)
	response = append(response, message.frame...)
	response = append(response, grease...)
	response, err = appendStatusFrame(response, OK(), DefaultMaxFrameSize)
	if err != nil {
		t.Fatal(err)
	}
	response = append(response, 0x40, 0x40, 0x00)
	stream := newUnaryTransportTestStream(response)
	close(stream.eof)

	actual, err := callUnaryTestClient(context.Background(), stream)
	if err != nil || actual.Value != "response" {
		t.Fatalf("Unary() = %#v, %v, want the response", actual, err)
	}
}

func TestTransportUnaryCancellationWhileAwaitingPeerEOF(t *testing.T) {
	stream := newUnaryTransportTestStream(encodeUnaryTestResponse(t))
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := callUnaryTestClient(ctx, stream)
		result <- err
	}()

	select {
	case <-stream.waitingForEOF:
	case <-time.After(time.Second):
		t.Fatal("Unary() did not reach peer EOF wait")
	}
	cancel()
	select {
	case err := <-result:
		// The server's STATUS arrived before the cancellation, so it decides
		// the outcome; cancelling only cuts the wait for the end of the stream.
		if err != nil {
			t.Fatalf("Unary() = %v, want the completed response", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Unary() did not return after context cancellation")
	}
	if got := stream.cancelReads.Load(); got == 0 {
		t.Fatal("Unary() did not cancel the receive direction")
	}
}

// streamingTestResponse starts a server-streaming call whose response is data.
func streamingTestResponse(t *testing.T, data []byte) (ServerStreamingCall[*testMessage], *unaryTransportTestStream) {
	t.Helper()
	stream := newUnaryTransportTestStream(data)
	close(stream.eof)
	client := newStreamClient(unaryTestOpener{stream: stream}, DefaultMaxFrameSize)
	call, err := ServerStreaming(context.Background(), client, "/service/method", &testMessage{}, func() *testMessage { return &testMessage{} })
	if err != nil {
		t.Fatal(err)
	}
	return call, stream
}

// TestTransportTakesTheAnswerBeforeHeaders checks that an ANSWER is not
// reported as the call's headers: Headers waits for the HEADERS behind it.
func TestTransportTakesTheAnswerBeforeHeaders(t *testing.T) {
	first, err := encodeMessage(&testMessage{Value: "one"})
	if err != nil {
		t.Fatal(err)
	}
	answer, err := appendAnswerFrame(nil, &wireAnswer{ConnectionMetadata: 1}, DefaultMaxFrameSize)
	if err != nil {
		t.Fatal(err)
	}
	response := concat(answer, headersBytes(t, Metadata{"x-h": []byte("1")}), first.frame, statusBytes(t, OK()))
	call, _ := streamingTestResponse(t, response)
	defer func() { _ = call.Close() }()
	if headers, err := call.Headers(); err != nil || string(headers["x-h"]) != "1" {
		t.Fatalf("Headers() = %v, %v", headers, err)
	}
	if message, err := call.Recv(); err != nil || message.Value != "one" {
		t.Fatalf("Recv() = %v, %v", message, err)
	}
	if _, err := call.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("Recv() = %v, want EOF", err)
	}
}

func TestTransportServerStreamingSkipsUnknownFramesAndReadsHeaders(t *testing.T) {
	grease := greaseFrame(0x21, 4)
	first, err := encodeMessage(&testMessage{Value: "one"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := encodeMessage(&testMessage{Value: "two"})
	if err != nil {
		t.Fatal(err)
	}
	status := NewStatus(CodeOK, "").WithMetadata(Metadata{"x-t": []byte("2")})
	response := concat(grease, headersBytes(t, Metadata{"x-h": []byte("1")}), greaseFrame(0x40, 2), first.frame, grease,
		second.frame, grease, statusBytes(t, status), greaseFrame(0x1f*3+0x21, 0), greaseFrame(0x40, 9))
	call, _ := streamingTestResponse(t, response)
	defer func() { _ = call.Close() }()

	headers, err := call.Headers()
	if err != nil || string(headers["x-h"]) != "1" {
		t.Fatalf("Headers() = %v, %v", headers, err)
	}
	for _, want := range []string{"one", "two"} {
		if message, err := call.Recv(); err != nil || message.Value != want {
			t.Fatalf("Recv() = %v, %v, want %q", message, err, want)
		}
	}
	if _, err := call.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("Recv() = %v, want EOF", err)
	}
	terminal, ok := call.TerminalStatus()
	if !ok || string(terminal.Metadata["x-t"]) != "2" {
		t.Fatalf("TerminalStatus() = %v, %t", terminal, ok)
	}
}

func TestTransportServerStreamingEndsMidFrame(t *testing.T) {
	first, err := encodeMessage(&testMessage{Value: "one"})
	if err != nil {
		t.Fatal(err)
	}
	for name, tail := range map[string][]byte{
		"mid-header":  {byte(frameTypeStatus)},
		"mid-length":  {0x00, 0x40},
		"mid-payload": {0x00, 0x04, 'a'},
		"mid-grease":  {0x21, 0x04, 0xee},
	} {
		t.Run(name, func(t *testing.T) {
			call, _ := streamingTestResponse(t, concat(first.frame, tail))
			defer func() { _ = call.Close() }()
			if message, err := call.Recv(); err != nil || message.Value != "one" {
				t.Fatalf("Recv() = %v, %v", message, err)
			}
			_, err := call.Recv()
			if err == nil || errors.Is(err, io.EOF) {
				t.Fatalf("Recv() = %v, want a failure for a stream that ends inside a frame", err)
			}
		})
	}
}

func TestTransportServerStreamingEndsBeforeStatus(t *testing.T) {
	first, err := encodeMessage(&testMessage{Value: "one"})
	if err != nil {
		t.Fatal(err)
	}
	call, _ := streamingTestResponse(t, first.frame)
	defer func() { _ = call.Close() }()
	if _, err := call.Recv(); err != nil {
		t.Fatal(err)
	}
	_, err = call.Recv()
	if reason, _ := responseStreamFailureReason(err); reason != "missing_terminal_status" || StatusFromError(err).Code != CodeInternal {
		t.Fatalf("Recv() = %v (reason %q), want Internal missing_terminal_status", err, reason)
	}
}

func TestTransportRejectsMisplacedHeaders(t *testing.T) {
	first, err := encodeMessage(&testMessage{Value: "one"})
	if err != nil {
		t.Fatal(err)
	}
	headers := headersBytes(t, Metadata{"x-h": []byte("1")})
	answer, err := appendAnswerFrame(nil, &wireAnswer{}, DefaultMaxFrameSize)
	if err != nil {
		t.Fatal(err)
	}
	for name, response := range map[string][]byte{
		"second HEADERS":        concat(headers, headers, first.frame, statusBytes(t, OK())),
		"HEADERS after MESSAGE": concat(first.frame, headers, statusBytes(t, OK())),
		"second ANSWER":         concat(answer, answer, first.frame, statusBytes(t, OK())),
		"ANSWER after HEADERS":  concat(headers, answer, first.frame, statusBytes(t, OK())),
		"ANSWER after MESSAGE":  concat(first.frame, answer, statusBytes(t, OK())),
		"REQUEST":               concat(testRequestBytes(t, requestFor("Echo", RPCKindUnary)), first.frame, statusBytes(t, OK())),
	} {
		t.Run(name, func(t *testing.T) {
			call, _ := streamingTestResponse(t, response)
			defer func() { _ = call.Close() }()
			var err error
			for err == nil {
				_, err = call.Recv()
			}
			if StatusFromError(err).Code != CodeInternal || errors.Is(err, io.EOF) {
				t.Fatalf("Recv() = %v, want Internal", err)
			}
		})
	}
}

func TestTransportRejectsOversizedResponseFrameBeforeReadingIt(t *testing.T) {
	stream := newUnaryTransportTestStream(appendFrameHeader(nil, frameTypeMessage, 1<<30))
	close(stream.eof)
	client := newStreamClient(unaryTestOpener{stream: stream}, 1024)
	allocated := measureAllocation(func() {
		_, err := Unary(context.Background(), client, "/service/method", &testMessage{}, func() *testMessage { return &testMessage{} })
		if StatusFromError(err).Code != CodeResourceExhausted {
			t.Fatalf("Unary() = %v, want ResourceExhausted", err)
		}
	})
	if allocated > 1<<20 {
		t.Fatalf("an oversized frame header made the client allocate %d bytes", allocated)
	}
}

// A Close while Recv waits for the end of the stream after STATUS is not a
// protocol error: the received status decides the outcome.
func TestTransportCloseWhileAwaitingEndAfterStatusReportsStatus(t *testing.T) {
	stream := newUnaryTransportTestStream(encodeUnaryTestResponse(t))
	client := newStreamClient(unaryTestOpener{stream: stream}, DefaultMaxFrameSize)
	call, err := ServerStreaming(context.Background(), client, "/service/method", &testMessage{}, func() *testMessage { return &testMessage{} })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := call.Recv(); err != nil {
		t.Fatalf("message: %v", err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := call.Recv()
		result <- err
	}()
	select {
	case <-stream.waitingForEOF:
	case <-time.After(testTimeout):
		t.Fatal("Recv did not wait for the end of the stream")
	}
	_ = call.Close()
	select {
	case err := <-result:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("Recv() racing Close() = %v, want io.EOF after the OK status", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Recv did not return after Close")
	}
	if status, ok := call.TerminalStatus(); !ok || !status.IsOK() {
		t.Fatalf("TerminalStatus() = %v, %t, want the received OK", status, ok)
	}
}

// MessageStream.Close is safe concurrently with a blocked Recv: the race
// detector sees no unordered access to the call's teardown state, and the
// Recv returns.
func TestTransportCloseMayRaceBlockedRecv(t *testing.T) {
	newResponse := func() *testMessage { return &testMessage{} }
	tests := map[string]func(t *testing.T, client *streamClient) (recv func() error, closeCall func()){
		"bidirectional streaming": func(t *testing.T, client *streamClient) (func() error, func()) {
			call, err := BidirectionalStreaming[*testMessage](context.Background(), client, "/service/method", newResponse)
			if err != nil {
				t.Fatal(err)
			}
			return func() error { _, err := call.Recv(); return err }, func() {
				_ = call.CloseSend()
				_ = call.Close()
			}
		},
		"server streaming": func(t *testing.T, client *streamClient) (func() error, func()) {
			call, err := ServerStreaming(context.Background(), client, "/service/method", &testMessage{}, newResponse)
			if err != nil {
				t.Fatal(err)
			}
			return func() error { _, err := call.Recv(); return err }, func() { _ = call.Close() }
		},
	}
	for name, start := range tests {
		t.Run(name, func(t *testing.T) {
			for range 100 {
				stream := newUnaryTransportTestStream(nil)
				recv, closeCall := start(t, newStreamClient(unaryTestOpener{stream: stream}, DefaultMaxFrameSize))
				result := make(chan error, 1)
				go func() { result <- recv() }()
				// Two closers: a Close and the Close of an erroring Recv are alike.
				var closers sync.WaitGroup
				for range 2 {
					closers.Go(closeCall)
				}
				closers.Wait()
				select {
				case err := <-result:
					if err == nil {
						t.Fatal("Recv() returned a message from an empty stream")
					}
				case <-time.After(testTimeout):
					t.Fatal("Recv did not return after Close")
				}
			}
		})
	}
}

// scriptedResponseCall runs a server-streaming call for a StringValue whose
// stream answers with response and then ends. It returns the messages the call
// received and the error that ended it, nil after the OK status.
func scriptedResponseCall(t *testing.T, response []byte, compression *compressionConfig, streams bool) ([]string, error) {
	t.Helper()
	stream := newUnaryTransportTestStream(response)
	close(stream.eof)
	client := newStreamClient(unaryTestOpener{stream: stream}, DefaultMaxFrameSize)
	if compression != nil {
		client.compression = newClientCompression(compression)
	}
	var options []CallOption
	if streams {
		client.streams = newStreamBudget(0, defaultClientStreamCompressionMemory, compression)
		options = append(options, WithStreamCompression(StreamCompression{Responses: true}))
	}
	call, err := ServerStreaming(t.Context(), client, testPath("Scripted"), wrapperspb.String("request"), newStringValue, options...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = call.Close() }()
	var received []string
	for {
		message, err := call.Recv()
		if errors.Is(err, io.EOF) {
			return received, nil
		}
		if err != nil {
			return received, err
		}
		received = append(received, message.GetValue())
	}
}

// TestClientReportsMalformedResponseFramesAsInternal checks that a response
// frame the client cannot decode fails the call with Internal, the server's
// fault, and not with the InvalidArgument a server reports for a malformed
// request; a message above the frame size limit stays ResourceExhausted.
func TestClientReportsMalformedResponseFramesAsInternal(t *testing.T) {
	vectors := loadZstdVectors(t)
	okStatus, err := appendStatusFrame(nil, OK(), DefaultMaxFrameSize)
	if err != nil {
		t.Fatal(err)
	}
	datagramCount := func(payload ...byte) []byte {
		return append(appendFrameHeader(nil, frameTypeDatagramCount, len(payload)), payload...)
	}
	plain := append(appendFrameHeader(nil, frameTypeMessage, 2), 0x0a, 0x00)

	type testCase struct {
		frames      []byte
		compression bool
		streams     bool
		want        Code
	}
	cases := map[string]testCase{
		"ZSTD_MESSAGE without accepted dictionaries": {frames: vectors["zstd_message.small.frame"], want: CodeInternal},
		"ZSTD_STREAM_MESSAGE without stream compression": {
			frames: vectors["zstd_stream_message.first.frame"], compression: true, want: CodeInternal,
		},
		"empty DATAGRAM_COUNT":                  {frames: datagramCount(), want: CodeInternal},
		"DATAGRAM_COUNT of two varints":         {frames: datagramCount(0x01, 0x02), want: CodeInternal},
		"DATAGRAM_COUNT longer than a varint":   {frames: datagramCount(make([]byte, 9)...), want: CodeInternal},
		"MESSAGE after DATAGRAM_COUNT":          {frames: append(datagramCount(0x00), plain...), want: CodeInternal},
		"ZSTD_MESSAGE after DATAGRAM_COUNT":     {frames: append(datagramCount(0x00), vectors["zstd_message.small.frame"]...), compression: true, want: CodeInternal},
		"ZSTD_STREAM_MESSAGE after a bad chunk": {frames: append(streamFrame(vectors["stream_bad.truncated.payload"]), vectors["zstd_stream_message.first.frame"]...), compression: true, streams: true, want: CodeInternal},
	}
	for key, payload := range vectors {
		name, isPayload := strings.CutSuffix(key, ".payload")
		if !isPayload {
			continue
		}
		switch {
		case strings.HasPrefix(name, "bad."):
			cases[name] = testCase{frames: compressedFrame(payload), compression: true, want: CodeInternal}
		case strings.HasPrefix(name, "too_large."):
			cases[name] = testCase{frames: compressedFrame(payload), compression: true, want: CodeResourceExhausted}
		case strings.HasPrefix(name, "stream_bad."):
			cases[name] = testCase{frames: streamFrame(payload), compression: true, streams: true, want: CodeInternal}
		case strings.HasPrefix(name, "stream_too_large."):
			cases[name] = testCase{frames: streamFrame(payload), compression: true, streams: true, want: CodeResourceExhausted}
		}
	}

	for name, test := range cases {
		t.Run(name, func(t *testing.T) {
			var compression *compressionConfig
			if test.compression {
				compression = testCompressionConfig(t)
			}
			response := append(bytes.Clone(test.frames), okStatus...)
			_, err := scriptedResponseCall(t, response, compression, test.streams)
			if got := StatusFromError(err).Code; got != test.want {
				t.Fatalf("error = %v (code %v), want %v", err, got, test.want)
			}
		})
	}

	// The same calls decode valid frames, so the failures above come from the
	// frames alone.
	sample := compressionSample(0)
	marshalled, err := proto.Marshal(sample)
	if err != nil {
		t.Fatal(err)
	}
	compressed := compressPayload(marshalled, testCompressionConfig(t).byType[compressedType].Dict).frame
	streamer := newStreamCompressor(newStreamBudget(0, defaultClientStreamCompressionMemory, nil), nil)
	defer streamer.close()
	streamer.start(sample)
	streamed, err := streamer.compressStream(marshalled, frameTypeZstdStreamMessage, len(marshalled))
	if err != nil {
		t.Fatal(err)
	}
	for name, test := range map[string]struct {
		frames  []byte
		streams bool
	}{
		"ZSTD_MESSAGE":        {frames: compressed},
		"ZSTD_STREAM_MESSAGE": {frames: streamed.frame, streams: true},
		"DATAGRAM_COUNT":      {frames: append(bytes.Clone(plain), datagramCount(0x00)...)},
	} {
		t.Run("valid "+name, func(t *testing.T) {
			response := append(bytes.Clone(test.frames), okStatus...)
			received, err := scriptedResponseCall(t, response, testCompressionConfig(t), test.streams)
			if err != nil || len(received) != 1 {
				t.Fatalf("received %q, %v; want one message", received, err)
			}
		})
	}
}
