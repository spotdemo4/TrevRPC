package trevrpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"trev.zip/llc/trevrpc/trevrpc-go/internal/zstd"
)

// streamTestClient returns the stream client that carries the calls of dialed,
// which a native transport takes from its channel, and its budget; a test-only
// client gets a budget of its own.
func streamTestClient(t testing.TB, dialed Transport) (*streamClient, *streamBudget) {
	t.Helper()
	if channel, ok := dialed.(*Channel); ok {
		generation, err := channel.callGeneration(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		client := generation.(*streamGeneration).client
		return client, client.streams
	}
	return dialed.(*streamClient), newStreamBudget(0, defaultClientStreamCompressionMemory, nil)
}

// fieldChat runs a bidirectional call that waits for each of streamTestMessages
// echoes, so that the ANSWER arrives before the second request, and returns how
// many requests arrived stream-compressed and how many of them field-compressed.
func fieldChat(t *testing.T, transport Transport) (compressed, fields int64) {
	t.Helper()
	chat, err := BidirectionalStreaming[*wrapperspb.StringValue](t.Context(), transport, testPath("StreamChat"), newStringValue, WithStreamCompression(StreamCompression{Requests: true, Responses: true}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = chat.Close() }()
	for i := range streamTestMessages {
		if err := chat.Send(compressionSample(i)); err != nil {
			t.Fatal(err)
		}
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
	return streamCompressedRequests.Load(), fieldCompressedRequests.Load()
}

// fieldFrames is the frames of one direction of a call that carry its messages,
// in order, with their types.
func fieldFrames(types []frameType) []frameType {
	var messages []frameType
	for _, typ := range types {
		switch typ {
		case frameTypeMessage, frameTypeZstdMessage, frameTypeZstdStreamMessage, frameTypeFieldMessage, frameTypeZstdFieldMessage:
			messages = append(messages, typ)
		}
	}
	return messages
}

// TestFieldCompressionOverEveryTransport runs a field-compressed call over each
// transport the server serves: field compression starts with the message after
// the ANSWER in the requests and with the first in the responses, and every
// context's memory is returned afterwards.
func TestFieldCompressionOverEveryTransport(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerStreamCompressionService)
	for _, transport := range testTransports {
		t.Run(transport.name, func(t *testing.T) {
			dialed := transport.dial(t, pki, listener)
			client, budget := streamTestClient(t, dialed)
			mu, log := streamClientFor(client, budget)

			// The first request goes before the answer; the others are field
			// compressed, with zstd on top from the third on.
			compressed, fields := fieldChat(t, dialed)
			if want := int64(streamTestMessages - 1); compressed != want || fields != want {
				t.Fatalf("server saw %d stream-compressed requests, %d of them field-compressed, want %d of both", compressed, fields, want)
			}

			mu.Lock()
			sent, received := (*log)[0].frames(t)
			mu.Unlock()
			requests := fieldFrames(sent)
			if len(requests) != streamTestMessages || requests[0] != frameTypeMessage {
				t.Fatalf("requests travelled as %v", requests)
			}
			for _, typ := range requests[1:] {
				if typ != frameTypeFieldMessage && typ != frameTypeZstdFieldMessage {
					t.Fatalf("requests travelled as %v", requests)
				}
			}
			responses := fieldFrames(received)
			if len(responses) != streamTestMessages {
				t.Fatalf("responses travelled as %v", responses)
			}
			for _, typ := range responses {
				if typ != frameTypeFieldMessage && typ != frameTypeZstdFieldMessage {
					t.Fatalf("responses travelled as %v", responses)
				}
			}
			if !strings.HasPrefix(fmt.Sprint(received), "[ANSWER ") {
				t.Fatalf("response frames %v", received)
			}
			waitForEmptyBudget(t, "client", budget)
			waitForEmptyBudget(t, "server", listener.server.freeze().streams)
		})
	}
}

// TestFieldCompressionNeedsBothSides checks that a call whose client or server
// has field compression off stream-compresses with zstd alone, from the third
// message.
func TestFieldCompressionNeedsBothSides(t *testing.T) {
	pki := newTestPKI(t)
	for _, test := range []struct {
		name            string
		server, client  bool
		wantFieldFrames bool
	}{
		{"both", false, false, true},
		{"server off", true, false, false},
		{"client off", false, true, false},
		{"both off", true, true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			listener := startTestListenerWith(t, pki, func(options *ServerOptions) { options.DisableFieldCompression = test.server }, registerStreamCompressionService)
			channel, err := testDial(t.Context(), listener.Addr().String(), DialOptions{TLSConfig: pki.client, Transport: TransportQUICOnly, DisableFieldCompression: test.client})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = channel.Close() })
			client, budget := streamTestClient(t, channel)
			mu, log := streamClientFor(client, budget)

			want, wantFields := int64(streamTestMessages-streamCompressionStart+1), int64(0)
			if test.wantFieldFrames {
				want, wantFields = streamTestMessages-1, streamTestMessages-1
			}
			if got, fields := fieldChat(t, channel); got != want || fields != wantFields {
				t.Fatalf("server saw %d compressed requests, %d of them field-compressed, want %d and %d", got, fields, want, wantFields)
			}
			mu.Lock()
			sent, received := (*log)[0].frames(t)
			mu.Unlock()
			var fields bool
			for _, typ := range append(fieldFrames(sent), fieldFrames(received)...) {
				fields = fields || typ == frameTypeFieldMessage || typ == frameTypeZstdFieldMessage
			}
			if fields != test.wantFieldFrames {
				t.Fatalf("sent %v, received %v; field frames wanted: %v", sent, received, test.wantFieldFrames)
			}
			if request := recordedRequest(t, (*log)[0]); request.FieldCompression == test.client {
				t.Fatalf("REQUEST field_compression = %v, with the client's DisableFieldCompression %v", request.FieldCompression, test.client)
			}
		})
	}
}

// TestFieldCompressionUploadsAndFeeds checks the two one-directional kinds of
// call: a feed, whose responses are field-compressed from the first, and an
// upload, whose requests are once the answer is in.
func TestFieldCompressionUploadsAndFeeds(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerStreamCompressionService)
	channel, err := testDial(t.Context(), listener.Addr().String(), DialOptions{TLSConfig: pki.client, Transport: TransportQUICOnly})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = channel.Close() })
	client, budget := streamTestClient(t, channel)
	mu, log := streamClientFor(client, budget)

	feed, err := ServerStreaming(t.Context(), channel, testPath("StreamFeed"), compressionSample(0), newStringValue, WithStreamCompression(StreamCompression{Responses: true}))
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
	mu.Lock()
	_, received := (*log)[0].frames(t)
	mu.Unlock()
	for _, typ := range fieldFrames(received) {
		if typ != frameTypeFieldMessage && typ != frameTypeZstdFieldMessage {
			t.Fatalf("the feed travelled as %v", received)
		}
	}
	if len(fieldFrames(received)) != streamTestMessages {
		t.Fatalf("the feed travelled as %v", received)
	}

	// The upload is optimistic, so its requests are stream-compressed before
	// the answer; field compression starts with it, as the writer reads it.
	upload, err := ClientStreaming[*wrapperspb.StringValue](t.Context(), channel, testPath("StreamUpload"), newStringValue, WithStreamCompression(StreamCompression{Requests: true}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = upload.Close() }()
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
	waitForEmptyBudget(t, "client", budget)
	waitForEmptyBudget(t, "server", listener.server.freeze().streams)
}

// fieldVectorFrames returns the golden payloads of sequence name as frames of
// type typ, and the messages they decode to.
func fieldVectorFrames(t testing.TB, vectors map[string][]byte, name string, typ frameType) (frames []byte, payloads, messages [][]byte) {
	t.Helper()
	payloads, messages = fieldVectorSequence(vectors, name)
	if len(payloads) == 0 {
		t.Fatalf("no vectors named %s", name)
	}
	for _, payload := range payloads {
		frames = append(frames, appendFrameHeader(nil, typ, len(payload))...)
		frames = append(frames, payload...)
	}
	return frames, payloads, messages
}

// TestFrameReaderDecodesFieldVectors checks that a reader that enabled field
// compression hands the golden FIELD_MESSAGE and ZSTD_FIELD_MESSAGE sequences
// on as MESSAGE frames, and that the ones that enabled less reject them.
func TestFrameReaderDecodesFieldVectors(t *testing.T) {
	names, vectors := loadFieldVectors(t)
	read := func(inflater *streamInflater, wire []byte, maxFrameSize int) ([][]byte, error) {
		reader := newFrameReader(bytes.NewReader(wire), maxFrameSize, -1)
		reader.stream = inflater
		if inflater != nil {
			defer inflater.close()
		}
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
	for _, test := range []struct {
		kind string
		typ  frameType
	}{{"fields", frameTypeFieldMessage}, {"zfields", frameTypeZstdFieldMessage}} {
		for _, name := range fieldVectorNames(names, test.kind) {
			t.Run(test.kind+"."+name, func(t *testing.T) {
				wire, _, want := fieldVectorFrames(t, vectors, test.kind+"."+name, test.typ)
				inflater := newStreamInflater(nil, nil).withFields(nil)
				got, err := read(inflater, wire, DefaultMaxFrameSize)
				if err != nil || len(got) != len(want) {
					t.Fatalf("%d messages, %v", len(got), err)
				}
				for i := range want {
					if !bytes.Equal(got[i], want[i]) {
						t.Fatalf("message %d = %x, want %x", i, got[i], want[i])
					}
				}
				if inflater.received.Load() != int64(len(want)) || inflater.fieldReceived.Load() != int64(len(want)) {
					t.Fatalf("counted %d messages, %d of them field-compressed, want %d of both", inflater.received.Load(), inflater.fieldReceived.Load(), len(want))
				}
			})
		}
	}

	metric, _, messages := fieldVectorFrames(t, vectors, "fields.metric", frameTypeFieldMessage)
	zmetric, _, _ := fieldVectorFrames(t, vectors, "zfields.metric", frameTypeZstdFieldMessage)
	for name, test := range map[string]struct {
		inflater *streamInflater
		wire     []byte
	}{
		"no stream compression":               {nil, metric},
		"zstd alone takes no field messages":  {newStreamInflater(nil, nil), metric},
		"fields alone take no zstd messages":  {newFieldInflater(nil), zmetric},
		"zstd alone takes no ZSTD_FIELD":      {newStreamInflater(nil, nil), zmetric},
		"no stream compression, ZSTD_FIELD":   {nil, zmetric},
		"fields alone take field messages ok": {nil, nil},
	} {
		if test.wire == nil {
			continue
		}
		if _, err := read(test.inflater, test.wire, DefaultMaxFrameSize); !isFrameDecodeError(err) {
			t.Errorf("%s: err = %v, want a decode error", name, err)
		}
	}
	if got, err := read(newFieldInflater(nil), metric, DefaultMaxFrameSize); err != nil || len(got) != len(messages) {
		t.Fatalf("fields alone: %d messages, %v", len(got), err)
	}

	// A message past the max frame size is too large, and ends the direction.
	longest := 0
	for _, message := range messages {
		longest = max(longest, len(message))
	}
	if _, err := read(newStreamInflater(nil, nil).withFields(nil), metric, longest-1); !isFrameTooLarge(err) {
		t.Fatalf("too large: err = %v", err)
	}

	// Every bad sequence fails its last payload as a decode error, after
	// decoding the ones before it.
	for _, name := range fieldVectorNames(names, "bad") {
		wire, payloads, _ := fieldVectorFrames(t, vectors, "bad."+name, frameTypeFieldMessage)
		got, err := read(newFieldInflater(nil), wire, DefaultMaxFrameSize)
		if !isFrameDecodeError(err) || len(got) != len(payloads)-1 {
			t.Errorf("bad.%s: %d messages, %v", name, len(got), err)
		}
	}
	// A failed payload ends the direction, valid ones after it included.
	bad, _, _ := fieldVectorFrames(t, vectors, "bad.missing_value", frameTypeFieldMessage)
	if got, err := read(newFieldInflater(nil), append(bad, metric...), DefaultMaxFrameSize); len(got) != 0 || !isFrameDecodeError(err) {
		t.Fatalf("after a failure: %d messages, %v", len(got), err)
	}
}

// TestStreamInflaterChargesFieldMessageSizes checks that the messages that
// field-compressed frames decode to count toward the cumulative limit like
// MESSAGE payloads.
func TestStreamInflaterChargesFieldMessageSizes(t *testing.T) {
	_, vectors := loadFieldVectors(t)
	payloads, messages := fieldVectorSequence(vectors, "fields.metric")
	for _, typ := range []frameType{frameTypeFieldMessage, frameTypeZstdFieldMessage} {
		prefix := "fields.metric"
		if typ == frameTypeZstdFieldMessage {
			prefix = "zfields.metric"
			payloads, messages = fieldVectorSequence(vectors, prefix)
		}
		wire := append(appendFrameHeader(nil, typ, len(payloads[0])), payloads[0]...)
		reader := newFrameReader(bytes.NewReader(wire), DefaultMaxFrameSize, len(messages[0])-1)
		reader.chargeMessages = true
		reader.stream = newStreamInflater(nil, nil).withFields(nil)
		if _, err := reader.next(); err == nil || StatusFromError(err).Code != CodeResourceExhausted {
			t.Fatalf("%s: err = %v, want the body limit", prefix, err)
		}
		reader.stream.close()
	}
}

func TestDatagramsAndMessageStreamsDropFieldMessages(t *testing.T) {
	_, vectors := loadFieldVectors(t)
	payloads, _ := fieldVectorSequence(vectors, "fields.metric")
	plain := append(appendFrameHeader(nil, frameTypeMessage, 2), "hi"...)
	for _, typ := range []frameType{frameTypeFieldMessage, frameTypeZstdFieldMessage} {
		frame := append(appendFrameHeader(nil, typ, len(payloads[0])), payloads[0]...)
		if walkDatagramFrames(append(bytes.Clone(plain), frame...), nil) {
			t.Fatalf("datagram with a %s accepted", typ)
		}
		reader := newFrameReader(bytes.NewReader(frame), DefaultMaxFrameSize, -1)
		reader.stream = newStreamInflater(nil, nil).withFields(nil)
		if _, err := reader.readMessageStreamMessage(); !isFrameDecodeError(err) {
			t.Fatalf("message stream with a %s: err = %v", typ, err)
		}
	}
}

// fieldRequest is a REQUEST of the StreamChat route offering what the flags say.
func fieldRequest(stream, fields bool) *wireRequest {
	request := requestFor("StreamChat", RPCKindBidirectionalStreaming)
	if stream {
		request.StreamCompression = streamCompressionEnabled
	}
	request.FieldCompression = fields
	return request
}

// fieldCall serves a StreamChat call whose requests are the frames of typ with
// payloads, and returns the response frames and the call's status.
func fieldCall(t *testing.T, server *Server, request *wireRequest, typ frameType, payloads [][]byte) ([]rawFrame, *Status) {
	t.Helper()
	var messages []byte
	for _, payload := range payloads {
		messages = append(messages, appendFrameHeader(nil, typ, len(payload))...)
		messages = append(messages, payload...)
	}
	stream, _ := serveTestStreamRaw(t, server, compressionTestRequest(t, request, messages))
	frames := parseRawFrames(t, stream)
	if len(frames) == 0 {
		t.Fatal("no response frames")
	}
	status, err := decodeStatus(frames[len(frames)-1].payload)
	if frames[len(frames)-1].typ != frameTypeStatus || err != nil {
		t.Fatalf("last frame %v: %v", frames[len(frames)-1].typ, err)
	}
	return frames, status
}

// TestServerDecodesFieldCompressedRequestsAndCompressesResponses sends the
// golden field-compressed sequences to the server by hand, as another
// runtime's client would.
func TestServerDecodesFieldCompressedRequestsAndCompressesResponses(t *testing.T) {
	_, vectors := loadFieldVectors(t)
	server := NewServer()
	registerStreamCompressionService(server)
	payloads, messages := fieldVectorSequence(vectors, "fields.metric")
	if len(payloads) < 10 {
		t.Fatalf("%d payloads", len(payloads))
	}
	zpayloads, zmessages := fieldVectorSequence(vectors, "zfields.metric")

	for _, test := range []struct {
		name     string
		typ      frameType
		payloads [][]byte
		messages [][]byte
	}{
		{"FIELD_MESSAGE", frameTypeFieldMessage, payloads, messages},
		{"ZSTD_FIELD_MESSAGE", frameTypeZstdFieldMessage, zpayloads, zmessages},
	} {
		t.Run(test.name, func(t *testing.T) {
			frames, status := fieldCall(t, server, fieldRequest(true, true), test.typ, test.payloads)
			// The ANSWER takes both, and every echo travels field-compressed.
			if frames[0].typ != frameTypeAnswer {
				t.Fatalf("first frame %v", frames[0].typ)
			}
			answer, err := decodeAnswer(frames[0].payload)
			if err != nil || !answer.StreamCompression || !answer.FieldCompression {
				t.Fatalf("ANSWER = %+v, %v", answer, err)
			}
			echoes := frames[1 : len(frames)-1]
			if len(echoes) != len(test.payloads) {
				t.Fatalf("%d echoes, want %d", len(echoes), len(test.payloads))
			}
			// The echoes decode, in order, to the messages they echo.
			receiver := newStreamInflater(nil, nil).withFields(nil)
			defer receiver.close()
			for i, echo := range echoes {
				if echo.typ != frameTypeFieldMessage && echo.typ != frameTypeZstdFieldMessage {
					t.Fatalf("echo %d is a %v", i, echo.typ)
				}
				got, err := receiver.inflate(echo.typ, echo.payload, DefaultMaxFrameSize, func(int) error { return nil })
				if err != nil || !bytes.Equal(got, test.messages[i]) {
					t.Fatalf("echo %d decoded to %x, %v; want %x", i, got, err, test.messages[i])
				}
			}
			if status.Code != CodeOK {
				t.Fatalf("status = %v", status)
			}
			if got, fields := streamCompressedRequests.Load(), fieldCompressedRequests.Load(); got != int64(len(test.payloads)) || fields != got {
				t.Fatalf("the handler saw %d compressed requests, %d of them field-compressed, want %d of both", got, fields, len(test.payloads))
			}
		})
	}

	// An offer of field compression alone gets an answer for it alone.
	frames, status := fieldCall(t, server, fieldRequest(false, true), frameTypeFieldMessage, payloads)
	answer, err := decodeAnswer(frames[0].payload)
	if frames[0].typ != frameTypeAnswer || err != nil || answer.StreamCompression || !answer.FieldCompression {
		t.Fatalf("ANSWER = %+v, %v", answer, err)
	}
	if status.Code != CodeOK || len(frames) != len(payloads)+2 {
		t.Fatalf("%d frames, status = %v", len(frames), status)
	}
	for _, f := range frames[1 : len(frames)-1] {
		if f.typ != frameTypeFieldMessage {
			t.Fatalf("echo is a %v", f.typ)
		}
	}
	// and takes no zstd frames.
	if _, status := fieldCall(t, server, fieldRequest(false, true), frameTypeZstdFieldMessage, zpayloads); status.Code != CodeInvalidArgument {
		t.Fatalf("ZSTD_FIELD_MESSAGE without stream compression: status = %v", status)
	}

	// Without the offer the server rejects field-compressed requests.
	for _, typ := range []frameType{frameTypeFieldMessage, frameTypeZstdFieldMessage} {
		input := payloads
		if typ == frameTypeZstdFieldMessage {
			input = zpayloads
		}
		for _, request := range []*wireRequest{fieldRequest(true, false), fieldRequest(false, false)} {
			if _, status := fieldCall(t, server, request, typ, input); status.Code != CodeInvalidArgument {
				t.Fatalf("%v without the offer %+v: status = %v", typ, request, status)
			}
		}
	}

	// A server with field compression off answers an offer without it, and
	// rejects the requests.
	off := NewServer()
	options := off.Options()
	options.DisableFieldCompression = true
	off.SetOptions(options)
	registerStreamCompressionService(off)
	frames, status = fieldCall(t, off, fieldRequest(true, true), frameTypeFieldMessage, payloads)
	if answer, err := decodeAnswer(frames[0].payload); err != nil || frames[0].typ != frameTypeAnswer || !answer.StreamCompression || answer.FieldCompression {
		t.Fatalf("ANSWER = %+v, %v", answer, err)
	}
	if status.Code != CodeInvalidArgument {
		t.Fatalf("a server without field compression: status = %v", status)
	}

	// An invalid payload fails the call.
	bad, _ := fieldVectorSequence(vectors, "bad.missing_value")
	if _, status := fieldCall(t, server, fieldRequest(true, true), frameTypeFieldMessage, bad); status.Code != CodeInvalidArgument {
		t.Fatalf("an invalid payload: status = %v", status)
	}
	// A message past the frame size fails it as too large.
	limited := NewServer()
	options = limited.Options()
	options.MaxFrameSize = len(messages[len(messages)-1]) - 1
	limited.SetOptions(options)
	registerStreamCompressionService(limited)
	frames = parseRawFrames(t, func() []byte {
		var wire []byte
		for _, payload := range payloads {
			wire = append(wire, appendFrameHeader(nil, frameTypeFieldMessage, len(payload))...)
			wire = append(wire, payload...)
		}
		out, _ := serveTestStreamRaw(t, limited, compressionTestRequest(t, fieldRequest(true, true), wire))
		return out
	}())
	if status, err := decodeStatus(frames[len(frames)-1].payload); err != nil || status.Code != CodeResourceExhausted {
		t.Fatalf("a message past the frame size: status = %v, %v", status, err)
	}
}

// TestNegotiateStreamsAnswersFieldCompression checks what the server enables
// for each combination of offer, route and budget.
func TestNegotiateStreamsAnswersFieldCompression(t *testing.T) {
	server := NewServer()
	echo := func(_ context.Context, requests MessageStream[*wrapperspb.StringValue]) (MessageStream[*wrapperspb.StringValue], error) {
		return requests, nil
	}
	RegisterBidirectionalStreaming(server, testPath("Both"), newStringValue, echo, RouteStreamCompression(StreamCompression{Requests: true, Responses: true}))
	RegisterBidirectionalStreaming(server, testPath("Requests"), newStringValue, echo, RouteStreamCompression(StreamCompression{Requests: true}))
	RegisterBidirectionalStreaming(server, testPath("Responses"), newStringValue, echo, RouteStreamCompression(StreamCompression{Responses: true}))
	RegisterBidirectionalStreaming(server, testPath("Droppable"), newStringValue, echo,
		RouteStreamCompression(StreamCompression{Requests: true, Responses: true}), RouteDelivery(MethodDelivery{Requests: DeliveryDroppable, Responses: DeliveryDroppable}))
	RegisterBidirectionalStreaming(server, testPath("Plain"), newStringValue, echo)
	runtime := server.freeze()
	none, enabled, optimistic := streamCompressionNone, streamCompressionEnabled, streamCompressionOptimistic
	for _, test := range []struct {
		method string
		offer  streamCompressionMode
		fields bool
		// The result: what the ANSWER says, whether responses are encoded, with
		// which compression, and whether the call is refused.
		zstdRequests, fieldRequests, responses, fieldResponses, zstdResponses, refused bool
	}{
		{"Both", enabled, true, true, true, true, true, true, false},
		{"Both", enabled, false, true, false, true, false, true, false},
		{"Both", none, true, false, true, true, true, false, false},
		{"Both", none, false, false, false, false, false, false, false},
		{"Requests", enabled, true, true, true, false, false, false, false},
		{"Requests", none, true, false, true, false, false, false, false},
		{"Responses", enabled, true, false, false, true, true, true, false},
		{"Responses", none, true, false, false, true, true, false, false},
		{"Droppable", enabled, true, false, false, false, false, false, false},
		{"Droppable", none, true, false, false, false, false, false, false},
		{"Plain", none, true, false, false, false, false, false, false},
		// Field-compressed requests are never optimistic, so an optimistic call
		// is answered for its zstd alone.
		{"Both", optimistic, true, true, true, true, true, true, false},
		{"Requests", optimistic, true, true, true, false, false, false, false},
		{"Responses", optimistic, true, false, false, false, false, false, true},
		{"Plain", optimistic, true, false, false, false, false, false, true},
	} {
		request := requestFor(test.method, RPCKindBidirectionalStreaming)
		request.StreamCompression = test.offer
		request.FieldCompression = test.fields
		streams, refused := runtime.negotiateStreams(request)
		got := struct{ zstdRequests, fieldRequests, responses, fieldResponses, zstdResponses, refused bool }{
			streams.decodesRequests(), streams.decodesFieldRequests(), streams.responseCompressor() != nil,
			streams.responseCompressor() != nil && streams.responseCompressor().fieldsEnabled.Load(),
			streams.responseCompressor() != nil && streams.responseCompressor().enabled.Load(),
			refused,
		}
		want := struct{ zstdRequests, fieldRequests, responses, fieldResponses, zstdResponses, refused bool }{
			test.zstdRequests, test.fieldRequests, test.responses, test.fieldResponses, test.zstdResponses, test.refused,
		}
		if got != want {
			t.Errorf("%s with %v and fields %v: %+v, want %+v", test.method, test.offer, test.fields, got, want)
		}
		if answer, answered := (&wireRequest{streams: streams}).answer(); answered != (test.zstdRequests || test.fieldRequests) || answer.StreamCompression != test.zstdRequests || answer.FieldCompression != test.fieldRequests {
			t.Errorf("%s with %v and fields %v: ANSWER %+v", test.method, test.offer, test.fields, answer)
		}
		streams.close()
	}
	if used := runtime.streams.used.Load(); used != 0 {
		t.Fatalf("budget holds %d bytes after the calls", used)
	}

	// A budget with no room for the field state, or none for zstd, enables
	// what it has room for.
	for _, test := range []struct {
		name                       string
		memory                     int64
		zstdRequests, fieldRequest bool
	}{
		{"room for all", 64 << 20, true, true},
		{"room for zstd alone", runtime.streams.decoderCost + fieldDecoderMemory - 1, true, false},
		{"room for the fields alone", fieldDecoderMemory, false, true},
		{"room for none", 1, false, false},
	} {
		budget := newStreamBudget(test.memory, 0, nil)
		limited := server.freeze()
		saved := limited.streams
		limited.streams = budget
		request := requestFor("Requests", RPCKindBidirectionalStreaming)
		request.StreamCompression, request.FieldCompression = enabled, true
		streams, _ := limited.negotiateStreams(request)
		if streams.decodesRequests() != test.zstdRequests || streams.decodesFieldRequests() != test.fieldRequest {
			t.Errorf("%s: zstd %v, fields %v", test.name, streams.decodesRequests(), streams.decodesFieldRequests())
		}
		streams.close()
		if budget != nil && budget.used.Load() != 0 {
			t.Errorf("%s: budget holds %d bytes", test.name, budget.used.Load())
		}
		limited.streams = saved
	}
}

// TestPrepareStreamsOffersFieldCompression checks what a client offers, and
// what its budget holds for it.
func TestPrepareStreamsOffersFieldCompression(t *testing.T) {
	both := StreamCompression{Requests: true, Responses: true}
	bidi, upload := RPCKindBidirectionalStreaming, RPCKindClientStreaming
	for _, test := range []struct {
		name                       string
		kind                       RPCKind
		allowed                    StreamCompression
		delivery                   MethodDelivery
		fieldsOff                  bool
		memory                     int64
		offers, decodes, encodes   bool
		zstdResponses, zstdRequest bool
	}{
		{"reliable", bidi, both, MethodDelivery{}, false, 0, true, true, true, true, true},
		{"fields off", bidi, both, MethodDelivery{}, true, 0, false, false, false, true, true},
		{"droppable requests", bidi, both, MethodDelivery{Requests: DeliveryDroppable}, false, 0, true, true, false, true, false},
		// A call whose responses stream offers field compression only with a
		// decoder for them: the server's route may send them field-compressed
		// whatever this side leaves out.
		{"droppable responses", bidi, both, MethodDelivery{Responses: DeliveryDroppable}, false, 0, false, false, false, false, true},
		{"unreliable responses", bidi, both, MethodDelivery{Responses: DeliveryUnreliable}, false, 0, false, false, false, false, true},
		{"responses not allowed", bidi, StreamCompression{Requests: true}, MethodDelivery{}, false, 0, false, false, false, false, true},
		// A call whose responses do not stream has none to decode, and offers
		// for its requests.
		{"upload", upload, StreamCompression{Requests: true}, MethodDelivery{}, false, 0, true, false, true, false, true},
		{"upload with droppable responses", upload, StreamCompression{Requests: true}, MethodDelivery{Responses: DeliveryDroppable}, false, 0, true, false, true, false, true},
		// Without room for the decoder of the responses the call offers none,
		// as it cannot decode what the server would send.
		{"no room for the field decoder", bidi, both, MethodDelivery{}, false, -1, false, false, false, true, true},
		// Without room for the first step of the encoder of the requests it
		// still decodes the responses, and offers for them.
		{"no room for the field encoder", bidi, both, MethodDelivery{}, false, -2, true, true, false, true, true},
		{"no room for the field encoder of an upload", upload, StreamCompression{Requests: true}, MethodDelivery{}, false, -3, false, false, false, false, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			budget := newStreamBudget(0, defaultClientStreamCompressionMemory, nil).withFields(!test.fieldsOff)
			switch test.memory {
			case -1:
				budget = newStreamBudget(budget.decoderCost+fieldDecoderMemory-1, 0, nil)
			case -2:
				budget = newStreamBudget(budget.decoderCost+fieldDecoderMemory+fieldReservationStep-1, 0, nil)
			case -3:
				budget = newStreamBudget(fieldReservationStep-1, 0, nil)
			}
			client := &streamClient{streams: budget, maxFrameSize: DefaultMaxFrameSize}
			request := requestFor("Chat", test.kind)
			request.streamCompression = test.allowed
			request.delivery = test.delivery
			streams := client.prepareStreams(request, nil)
			defer streams.close()
			if request.FieldCompression != test.offers {
				t.Fatalf("offered field compression = %v, want %v", request.FieldCompression, test.offers)
			}
			if got := streams.responseInflater() != nil && streams.responseInflater().fields != nil; got != test.decodes {
				t.Fatalf("decodes field messages = %v, want %v", got, test.decodes)
			}
			if got := streams.requestCompressor() != nil && streams.requestCompressor().fields != nil; got != test.encodes {
				t.Fatalf("encodes field messages = %v, want %v", got, test.encodes)
			}
			if (streams.responseInflater() != nil) != test.zstdResponses || (streams.requestCompressor() != nil) != test.zstdRequest {
				t.Fatalf("zstd responses %v, requests %v", streams.responseInflater() != nil, streams.requestCompressor() != nil)
			}
			// The ANSWER enables what it says, and the direction is not
			// enabled before.
			if compressor := streams.requestCompressor(); compressor != nil {
				if compressor.fieldsEnabled.Load() || compressor.enabled.Load() {
					t.Fatal("the request direction is enabled before the ANSWER")
				}
				streams.learn(wireAnswer{FieldCompression: true})
				if compressor.fieldsEnabled.Load() != test.encodes || compressor.enabled.Load() {
					t.Fatalf("after an ANSWER for fields: fields %v, zstd %v", compressor.fieldsEnabled.Load(), compressor.enabled.Load())
				}
				streams.learn(wireAnswer{StreamCompression: true})
				if !compressor.enabled.Load() {
					t.Fatal("an ANSWER for zstd did not enable it")
				}
			}
		})
	}
}

// TestStreamCompressorSendsFieldFrames follows one direction through its
// enabling: per message before it, field messages once enabled, zstd on top
// from the third message while it pays, and a receiver decodes every frame.
func TestStreamCompressorSendsFieldFrames(t *testing.T) {
	budget := newStreamBudget(0, defaultClientStreamCompressionMemory, nil)
	compressor := newStreamCompressor(budget, nil)
	compressor.attachFields(budget, DefaultMaxFrameSize)
	defer compressor.close()
	compressor.enable()
	receiver := newStreamInflater(nil, nil).withFields(nil)
	defer receiver.close()

	var types []frameType
	for i := range 6 {
		if i == 2 {
			compressor.enableFields()
		}
		sample := compressionSample(i)
		encoded, err := compressor.encode(sample)
		if err != nil {
			t.Fatal(err)
		}
		frames := parseRawFrames(t, encoded.frame)
		if len(frames) != 1 {
			t.Fatalf("message %d framed as %v", i, frames)
		}
		types = append(types, frames[0].typ)
		want, err := proto.Marshal(sample)
		if err != nil {
			t.Fatal(err)
		}
		if encoded.size != len(want) {
			t.Fatalf("message %d size %d, want %d", i, encoded.size, len(want))
		}
		var got []byte
		switch frames[0].typ {
		case frameTypeMessage:
			got = frames[0].payload
		default:
			if got, err = receiver.inflate(frames[0].typ, frames[0].payload, DefaultMaxFrameSize, func(int) error { return nil }); err != nil {
				t.Fatalf("message %d: %v", i, err)
			}
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("message %d decoded to %x, want %x", i, got, want)
		}
	}
	// Two before field compression, whose first message is the third, which
	// starts the zstd context; then zstd stays on while it pays.
	if types[0] != frameTypeMessage || types[1] != frameTypeMessage || types[2] != frameTypeZstdFieldMessage {
		t.Fatalf("frames %v", types)
	}
	for _, typ := range types[3:] {
		if typ != frameTypeFieldMessage && typ != frameTypeZstdFieldMessage {
			t.Fatalf("frames %v", types)
		}
	}
	if want := budget.encoderCost + fieldReservationStep; budget.used.Load() != want {
		t.Fatalf("budget holds %d, want %d", budget.used.Load(), want)
	}
	compressor.close()
	if budget.used.Load() != 0 {
		t.Fatalf("budget holds %d after close", budget.used.Load())
	}
}

// TestStreamCompressorSendsMessagesTheFieldEncoderDeclinesAnotherWay checks that
// a message that cannot go field by field travels as the other frames do, and
// leaves the field state as it was.
func TestStreamCompressorSendsMessagesTheFieldEncoderDeclinesAnotherWay(t *testing.T) {
	budget := newStreamBudget(0, defaultClientStreamCompressionMemory, nil)
	compressor := newStreamCompressor(budget, nil)
	compressor.attachFields(budget, DefaultMaxFrameSize)
	compressor.enableFields()
	defer compressor.close()
	receiver := newFieldInflater(nil)
	defer receiver.close()
	var types []frameType
	for _, message := range []*wrapperspb.StringValue{compressionSample(0), nonCanonicalMessage(t), compressionSample(1)} {
		encoded, err := compressor.encode(message)
		if err != nil {
			t.Fatal(err)
		}
		frame := parseRawFrames(t, encoded.frame)[0]
		types = append(types, frame.typ)
		if frame.typ == frameTypeFieldMessage {
			if _, err := receiver.inflate(frame.typ, frame.payload, DefaultMaxFrameSize, func(int) error { return nil }); err != nil {
				t.Fatalf("%v: %v", types, err)
			}
		}
	}
	if want := "[FIELD_MESSAGE MESSAGE FIELD_MESSAGE]"; fmt.Sprint(types) != want {
		t.Fatalf("frames %v, want %s", types, want)
	}
}

// nonCanonicalMessage is a message with an unknown field whose varint is
// longer than necessary, which field compression cannot reproduce.
func nonCanonicalMessage(t testing.TB) *wrapperspb.StringValue {
	t.Helper()
	message := new(wrapperspb.StringValue)
	if err := proto.Unmarshal([]byte{0x08, 0x81, 0x00}, message); err != nil {
		t.Fatal(err)
	}
	return message
}

// TestStreamCompressorStopsFieldCompressionPastTheFrameSize checks that a
// payload the receiver would refuse is not sent, and that the direction sends
// no more field messages after it: the receiver has not seen the message.
func TestStreamCompressorStopsFieldCompressionPastTheFrameSize(t *testing.T) {
	budget := newStreamBudget(0, defaultClientStreamCompressionMemory, nil)
	compressor := newStreamCompressor(budget, nil)
	compressor.attachFields(budget, 4)
	compressor.enableFields()
	defer compressor.close()
	var types []frameType
	for i := range 3 {
		encoded, err := compressor.encode(wrapperspb.String(strings.Repeat("x", 3+i)))
		if err != nil {
			t.Fatal(err)
		}
		types = append(types, parseRawFrames(t, encoded.frame)[0].typ)
	}
	if want := "[MESSAGE MESSAGE MESSAGE]"; fmt.Sprint(types) != want {
		t.Fatalf("frames %v, want %s", types, want)
	}
}

func TestFieldGateTriesZstdAgainEvery32Messages(t *testing.T) {
	gate := newFieldGate()
	if !gate.compress() {
		t.Fatal("a new gate does not compress")
	}
	// Zstd that makes messages larger turns it off, and a probe tries it again.
	for gate.savings > 0 {
		gate.record(100, 104)
	}
	var skipped int
	for !gate.compress() {
		skipped++
	}
	if skipped != fieldProbeEvery {
		t.Fatalf("skipped %d messages, want %d", skipped, fieldProbeEvery)
	}
	// Savings turn it on, and it stays on while they last.
	gate.record(100, 20)
	for range 10 {
		if !gate.compress() {
			t.Fatal("the gate is off while zstd saves bytes")
		}
		gate.record(100, 20)
	}
}

// TestFieldCompressionRandomCallsRoundTrip runs random messages through a
// compressor and an inflater, as a call's two ends do, with zstd gated on and
// off.
func TestFieldCompressionRandomCallsRoundTrip(t *testing.T) {
	budget := newStreamBudget(0, defaultClientStreamCompressionMemory, nil)
	for seed := range uint64(5) {
		rng := rand.New(rand.NewPCG(seed, 9))
		compressor := newStreamCompressor(budget, nil)
		compressor.attachFields(budget, DefaultMaxFrameSize)
		compressor.enable()
		compressor.enableFields()
		receiver := newStreamInflater(nil, nil).withFields(nil)
		var wire []byte
		var want [][]byte
		for range 200 {
			value := randomFieldMessage(rng, 0)
			// Messages of a type with one string field and unknown fields, so
			// that the random structure is what travels.
			message := new(wrapperspb.StringValue)
			if err := proto.Unmarshal(value, message); err != nil {
				continue
			}
			marshalled, err := proto.Marshal(message)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := compressor.encode(message)
			if err != nil {
				t.Fatal(err)
			}
			wire = append(wire, encoded.frame...)
			want = append(want, marshalled)
		}
		reader := newFrameReader(bytes.NewReader(wire), DefaultMaxFrameSize, -1)
		reader.stream = receiver
		for i, message := range want {
			next, err := reader.next()
			if err != nil {
				t.Fatalf("seed %d, message %d: %v", seed, i, err)
			}
			if !bytes.Equal(next.payload, message) {
				t.Fatalf("seed %d, message %d: decoded %x, want %x", seed, i, next.payload, message)
			}
		}
		compressor.close()
		receiver.close()
	}
	if budget.used.Load() != 0 {
		t.Fatalf("budget holds %d bytes", budget.used.Load())
	}
}

// TestStreamCompressorReservesWhatItsStateHoldsInSteps checks that a field
// sender holds one step of the budget at first, grows by steps as its state
// does, and gives it all back when the budget cannot grow.
func TestStreamCompressorReservesWhatItsStateHoldsInSteps(t *testing.T) {
	// Sixteen string fields of random values: their tables grow past the first
	// step, which a budget of 40 KiB has no room to follow with a second.
	rng := rand.New(rand.NewPCG(9, 9))
	randomMessage := func() []byte {
		var message []byte
		for field := uint64(1); field <= 16; field++ {
			value := make([]byte, 60)
			for i := range value {
				value[i] = byte(rng.Uint32())
			}
			message = fieldLengthDelimited(message, field, value)
		}
		return message
	}
	for _, test := range []struct {
		name   string
		budget int64
		stops  bool
	}{
		{"cannot grow", 40 << 10, true},
		{"can grow", 1 << 20, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			budget := newStreamBudget(test.budget, 0, nil)
			compressor := newStreamCompressor(budget, nil)
			if !compressor.attachFields(budget, DefaultMaxFrameSize) {
				t.Fatal("no room for the first step")
			}
			compressor.enableFields()
			defer compressor.close()
			if got := budget.used.Load(); got != fieldReservationStep {
				t.Fatalf("a new sender reserves %d bytes, want %d", got, fieldReservationStep)
			}
			var types []frameType
			for range 200 {
				encoded, err := compressor.encodeMarshalled(randomMessage(), wrapperspb.String(""))
				if err != nil {
					t.Fatal(err)
				}
				types = append(types, parseRawFrames(t, encoded.frame)[0].typ)
				// The reservation covers the state, in whole steps, while the
				// sender runs; it does not shrink when the state does.
				if f := compressor.fields; !f.stopped {
					held := int64(f.encoder.held)
					if reserved := budget.used.Load(); reserved < held || reserved%fieldReservationStep != 0 {
						t.Fatalf("the sender holds %d bytes and reserves %d", held, reserved)
					}
				}
			}
			if types[0] != frameTypeFieldMessage {
				t.Fatalf("the first frame is a %v", types[0])
			}
			stopped := slices.Index(types, frameTypeMessage)
			if test.stops {
				if stopped < 0 {
					t.Fatal("the sender never stopped")
				}
				for _, typ := range types[stopped:] {
					if typ != frameTypeMessage {
						t.Fatalf("a %v after the sender stopped", typ)
					}
				}
				// Stopped, it holds nothing of the budget.
				if got := budget.used.Load(); got != 0 {
					t.Fatalf("a stopped sender holds %d bytes", got)
				}
			} else {
				if stopped >= 0 {
					t.Fatalf("the sender stopped at message %d with room to grow", stopped)
				}
				if got := budget.used.Load(); got <= fieldReservationStep {
					t.Fatalf("the sender holds %d bytes after 200 messages of random values", got)
				}
			}
			compressor.close()
			if got := budget.used.Load(); got != 0 {
				t.Fatalf("budget holds %d bytes after close", got)
			}
		})
	}
}

// replayFieldBudget is the stream compression memory of the server of
// TestACallRefusedForZstdIsReplayedWithFieldCompression: 300 KiB. A bidirectional
// call takes 246 KiB for the field decoder of its requests and the first 32 KiB
// step of the field sender of its responses, 278 KiB together; the zstd decoder
// of its requests, which the optimistic call needs as well, costs 320 KiB in
// the purego build and 350 KiB with libzstd, so it does not fit.
const replayFieldBudget = 300 << 10

// TestACallRefusedForZstdIsReplayedWithFieldCompression checks that a server
// with room for a request direction's field decoder but not for its zstd
// context refuses the optimistic call it cannot stream-decode, and answers the
// replay with field compression alone, which the replayed call then uses. The
// call waits for each echo, which always comes after the replay's ANSWER on the
// same stream, so every request after the first travels field-compressed.
func TestACallRefusedForZstdIsReplayedWithFieldCompression(t *testing.T) {
	zstdDecoder := zstd.StreamDecoderCost(zstd.StreamWindowLog)
	if replayFieldBudget < fieldDecoderMemory+fieldReservationStep || replayFieldBudget >= zstdDecoder {
		t.Fatalf("budget %d is not between the field decoder and a field sender's step (%d) and the zstd decoder (%d)", replayFieldBudget, fieldDecoderMemory+fieldReservationStep, zstdDecoder)
	}
	pki := newTestPKI(t)
	authorizer := &recordingAuthorizer{}
	listener := startTestListenerWith(t, pki, func(options *ServerOptions) { options.StreamCompressionMemory = replayFieldBudget }, func(server *Server) {
		server.SetAuthorizer(authorizer)
		registerStreamCompressionService(server)
	})
	for _, test := range []struct {
		name   string
		policy TransportPolicy
	}{
		{"quic", TransportQUICOnly},
		{"qmux", TransportTCPOnly},
	} {
		t.Run(test.name, func(t *testing.T) {
			channel, err := testDial(t.Context(), listener.Addr().String(), DialOptions{TLSConfig: pki.client, Transport: test.policy, TCPAddr: listener.TCPAddr().String()})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = channel.Close() })
			client, budget := streamTestClient(t, channel)
			mu, log := streamClientFor(client, budget)
			before := authorizer.calls.Load()

			// fieldChat waits for each echo before the next send.
			compressed, fields := fieldChat(t, channel)
			// Every message after the first echo travels field-compressed; the first does too
			// when the replay is answered before it is sent.
			if least := int64(streamTestMessages - 1); fields < least || compressed != fields {
				t.Fatalf("%d requests arrived stream-compressed, %d of them field-compressed, want at least %d, all field-compressed", compressed, fields, least)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(*log) != 2 {
				t.Fatalf("%d streams, want the refused call and its replay", len(*log))
			}
			if request := recordedRequest(t, (*log)[0]); request.StreamCompression != streamCompressionOptimistic || !request.FieldCompression {
				t.Fatalf("the first REQUEST offers %v and field compression %v", request.StreamCompression, request.FieldCompression)
			}
			if request := recordedRequest(t, (*log)[1]); request.StreamCompression != streamCompressionEnabled || !request.FieldCompression {
				t.Fatalf("the replayed REQUEST offers %v and field compression %v", request.StreamCompression, request.FieldCompression)
			}
			// The server answered the replay for field compression alone.
			_, received := (*log)[1].rawFrames(t)
			if len(received) == 0 || received[0].typ != frameTypeAnswer {
				t.Fatalf("the replay's response starts with %v", received)
			}
			answer, err := decodeAnswer(received[0].payload)
			if err != nil || answer.StreamCompression || !answer.FieldCompression {
				t.Fatalf("the replay's ANSWER = %+v, %v", answer, err)
			}
			// Each call is authorized twice: refused, then replayed.
			if calls := authorizer.calls.Load() - before; calls != 2 {
				t.Fatalf("the authorizer ran %d times, want 2", calls)
			}
		})
	}
}

// TestStreamCompressorConvertsAMessageOnlyWhenItNeedsTo checks that a direction
// that compresses nothing yet encodes a message as a per-message compressor
// does, without converting it for the protobuf runtime again: a legacy message
// costs allocations to convert.
func TestStreamCompressorConvertsAMessageOnlyWhenItNeedsTo(t *testing.T) {
	message := &testMessage{Value: "legacy message"}
	budget := newStreamBudget(0, defaultClientStreamCompressionMemory, nil)
	compressor := newStreamCompressor(budget, nil)
	defer compressor.close()
	var none *messageCompressor
	base := testing.AllocsPerRun(100, func() {
		if _, err := none.encode(message); err != nil {
			t.Fatal(err)
		}
	})
	// Not enabled, before the start of the context, and with field compression
	// attached but not enabled.
	compressor.attachFields(budget, DefaultMaxFrameSize)
	got := testing.AllocsPerRun(100, func() {
		compressor.sent = 0
		if _, err := compressor.encode(message); err != nil {
			t.Fatal(err)
		}
	})
	if got > base {
		t.Fatalf("a direction that compresses nothing allocates %v times per message, a per-message compressor %v", got, base)
	}
}
