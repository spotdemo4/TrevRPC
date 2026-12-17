package trevrpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/quicvarint"
)

const (
	droppableChatPath      = "/example.Greeter/DroppableChat"
	droppableBurstPath     = "/example.Greeter/DroppableBurst"
	droppableSupersedePath = "/example.Greeter/DroppableSupersede"
	unreliableChatPath     = "/example.Greeter/UnreliableChat"

	droppableBurstSize = 20
)

var bothDroppable = WithDelivery(MethodDelivery{Requests: DeliveryDroppable, Responses: DeliveryDroppable})

// registerMessageStreamService registers a bidirectional echo whose responses
// are droppable, one whose responses are unreliable, a server-streaming burst
// of droppable responses, and a server-streaming call that supersedes its
// first responses. The echoes take their request messages however they come.
func registerMessageStreamService(server *Server) {
	for path, delivery := range map[string]Delivery{droppableChatPath: DeliveryDroppable, unreliableChatPath: DeliveryUnreliable} {
		RegisterBidirectionalStreaming(server, path, newTestMessage,
			func(ctx context.Context, requests MessageStream[*testMessage]) (MessageStream[*testMessage], error) {
				return &datagramChatStream{ctx: ctx, requests: requests}, nil
			}, RouteDelivery(MethodDelivery{Responses: delivery}))
	}
	RegisterServerStreaming(server, droppableBurstPath, newTestMessage,
		func(context.Context, *testMessage) (MessageStream[*testMessage], error) {
			messages := make([]*testMessage, droppableBurstSize)
			for i := range messages {
				messages[i] = &testMessage{Value: "burst " + strconv.Itoa(i)}
			}
			return StreamOf(messages...), nil
		}, RouteDelivery(MethodDelivery{Responses: DeliveryDroppable}))
	RegisterServerStreaming(server, droppableSupersedePath, newTestMessage,
		func(ctx context.Context, _ *testMessage) (MessageStream[*testMessage], error) {
			return &supersedingStream{ctx: ctx, size: supersedeOldSize}, nil
		}, RouteDelivery(MethodDelivery{Responses: DeliveryDroppable}))
}

// supersedeOldSize is the size of the old messages of DroppableSupersede: more
// than the stream receive window of the raw client that calls it, so their
// streams are still being written when the handler supersedes them.
const supersedeOldSize = 8 << 10

// supersedingStream sends three messages of size bytes, waits for them to be
// on message streams that are still being written, supersedes them, closes
// superseded if it has one, and sends one more.
type supersedingStream struct {
	ctx        context.Context
	size       int
	superseded chan<- struct{}
	sent       int
}

func (s *supersedingStream) Recv() (*testMessage, error) {
	s.sent++
	switch {
	case s.sent <= 3:
		return &testMessage{Value: "old " + strconv.Itoa(s.sent) + strings.Repeat(".", s.size)}, nil
	case s.sent == 4:
		out := s.ctx.Value(handlerContextKey{}).(*callState).request.flow.out
		if !waitUntil(func() bool { return out.writing() == 3 }) {
			return nil, Internal("the old messages were never put on message streams")
		}
		if err := SupersedeResponses(s.ctx); err != nil {
			return nil, err
		}
		if out.writing() != 0 || out.count() != 0 {
			return nil, Internal("the old streams are still being written, or count")
		}
		if s.superseded != nil {
			close(s.superseded)
		}
		return &testMessage{Value: "new"}, nil
	}
	return nil, io.EOF
}

// writing returns how many of the sender's streams are still being written.
func (s *messageStreamSender) writing() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, stream := range s.active {
		if stream != nil {
			n++
		}
	}
	return n
}

func (*supersedingStream) Close() error { return nil }

// streamMessagesOf returns how many messages the client's connection of
// channel received on message streams.
func streamMessagesOf(t *testing.T, channel *Channel) int64 {
	t.Helper()
	generation, err := channel.currentGeneration()
	if err != nil {
		t.Fatal(err)
	}
	return generation.(*streamGeneration).client.datagrams.streamMessages.Load()
}

func TestNativeQUICDroppableResponsesTravelOnMessageStreamsAndTheCallWaitsForAllOfThem(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerMessageStreamService)
	channel := dialNative(t, pki, listener)

	// The burst ends right behind its last message, so the streams race the
	// STATUS: STREAM_COUNT makes the client wait for them. Repeat to give the
	// race a chance.
	for round := range 10 {
		ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
		before := streamMessagesOf(t, channel)
		call, err := ServerStreaming[*testMessage, *testMessage](ctx, channel, droppableBurstPath, &testMessage{}, newTestMessage,
			WithDelivery(MethodDelivery{Responses: DeliveryDroppable}))
		if err != nil {
			t.Fatal(err)
		}
		seen := map[string]bool{}
		for message, err := range Messages(call) {
			if err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
			seen[message.Value] = true
		}
		cancel()
		if len(seen) != droppableBurstSize {
			t.Fatalf("round %d: %d distinct messages arrived, want %d", round, len(seen), droppableBurstSize)
		}
		if got := streamMessagesOf(t, channel) - before; got != droppableBurstSize {
			t.Fatalf("round %d: %d messages arrived on message streams, want %d", round, got, droppableBurstSize)
		}
	}
}

func TestWebTransportDroppableResponsesTravelOnMessageStreams(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerMessageStreamService)
	client, _ := dialCountingWebTransport(t, pki, listener)

	for round := range 5 {
		ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
		before := client.datagrams.streamMessages.Load()
		call, err := ServerStreaming[*testMessage, *testMessage](ctx, client, droppableBurstPath, &testMessage{}, newTestMessage,
			WithDelivery(MethodDelivery{Responses: DeliveryDroppable}))
		if err != nil {
			t.Fatal(err)
		}
		seen := map[string]bool{}
		for message, err := range Messages(call) {
			if err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
			seen[message.Value] = true
		}
		cancel()
		if len(seen) != droppableBurstSize {
			t.Fatalf("round %d: %d distinct messages arrived, want %d", round, len(seen), droppableBurstSize)
		}
		if got := client.datagrams.streamMessages.Load() - before; got != droppableBurstSize {
			t.Fatalf("round %d: %d messages arrived on message streams, want %d", round, got, droppableBurstSize)
		}
	}
}

func TestNativeQUICDroppableRequestsGoOnMessageStreamsOnceTheServerAnswered(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerMessageStreamService)
	channel := dialNative(t, pki, listener)

	// The first message may leave before the ANSWER arrives, on the call's
	// stream; every later one waits for its echo, which came after the ANSWER.
	const count = 30
	before := streamMessagesOf(t, channel)
	trailers := chat2(t, channel, droppableChatPath, numbered(count), bothDroppable)
	if got := trailerCount(t, trailers, receivedTrailer); got != count {
		t.Fatalf("server received %d requests, want %d", got, count)
	}
	if got := trailerCount(t, trailers, streamsTrailer); got < count-1 {
		t.Fatalf("%d requests arrived on message streams, want all but the first", got)
	}
	if got := trailerCount(t, trailers, datagramsTrailer); got != 0 {
		t.Fatalf("%d requests arrived as datagrams, want none", got)
	}
	if got := streamMessagesOf(t, channel) - before; got != count {
		t.Fatalf("%d responses arrived on message streams, want %d", got, count)
	}
}

func TestWebTransportDroppableRequestsGoOnMessageStreams(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerMessageStreamService)
	client, _ := dialCountingWebTransport(t, pki, listener)

	const count = 20
	trailers := chat2(t, client, droppableChatPath, numbered(count), bothDroppable)
	if got := trailerCount(t, trailers, receivedTrailer); got != count {
		t.Fatalf("server received %d requests, want %d", got, count)
	}
	if got := trailerCount(t, trailers, streamsTrailer); got < count-1 {
		t.Fatalf("%d requests arrived on message streams, want all but the first", got)
	}
	if got := client.datagrams.streamMessages.Load(); got != count {
		t.Fatalf("%d responses arrived on message streams, want %d", got, count)
	}
}

func TestUnreliableMessagesThatDoNotFitADatagramGoOnMessageStreams(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerMessageStreamService)
	channel := dialNative(t, pki, listener)

	large := strings.Repeat("x", 8<<10)
	before := streamMessagesOf(t, channel)
	trailers := chat2(t, channel, unreliableChatPath, []string{large, large, large, large}, bothUnreliable)
	if got := trailerCount(t, trailers, receivedTrailer); got != 4 {
		t.Fatalf("server received %d requests, want 4", got)
	}
	if got := trailerCount(t, trailers, datagramsTrailer); got != 0 {
		t.Fatalf("%d requests arrived as datagrams, but none fits one", got)
	}
	if got := trailerCount(t, trailers, streamsTrailer); got < 3 {
		t.Fatalf("%d requests arrived on message streams, want all but the first", got)
	}
	if got := streamMessagesOf(t, channel) - before; got != 4 {
		t.Fatalf("%d responses arrived on message streams, want 4", got)
	}
}

func TestTransportsWithoutMessageStreamsKeepEveryMessageOnTheCallsStream(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerMessageStreamService)
	for _, transport := range testTransports {
		if transport.kind == TransportQUIC || transport.kind == TransportWebTransport {
			continue
		}
		t.Run(transport.name, func(t *testing.T) {
			client := transport.dial(t, pki, listener)
			trailers := chat2(t, client, droppableChatPath, numbered(10), bothDroppable)
			if got := trailerCount(t, trailers, receivedTrailer); got != 10 {
				t.Fatalf("server received %d requests, want 10", got)
			}
			if got := trailerCount(t, trailers, streamsTrailer); got != 0 {
				t.Fatalf("%d requests arrived on message streams, want none", got)
			}
		})
	}
}

func TestSupersedeRequestsAbandonsMessagesAndTheCallStillCompletes(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerMessageStreamService)
	channel := dialNative(t, pki, listener)

	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	call, err := BidirectionalStreaming[*testMessage, *testMessage](ctx, channel, droppableChatPath, newTestMessage, bothDroppable)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = call.Close() }()
	// The first echo tells that the ANSWER arrived. After it, the stale
	// messages go on message streams, and SupersedeRequests resets whichever of
	// them is unfinished.
	if err := call.Send(&testMessage{Value: "first"}); err != nil {
		t.Fatal(err)
	}
	if _, err := call.Recv(); err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		if err := call.Send(&testMessage{Value: "stale " + strconv.Itoa(i)}); err != nil {
			t.Fatal(err)
		}
	}
	call.SupersedeRequests()
	if err := call.Send(&testMessage{Value: "final"}); err != nil {
		t.Fatal(err)
	}
	if err := call.CloseSend(); err != nil {
		t.Fatal(err)
	}
	// The call ends cleanly, however many of the stale messages made it, and
	// the final one always does: the client resets only streams it is still
	// writing, which the server cannot have read in full, so its STREAM_COUNT
	// matches what the server counts and the server waits for the final message.
	sawFinal := false
	for {
		reply, err := call.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		if reply.Value == "FINAL" {
			sawFinal = true
		}
	}
	if status, ok := call.TerminalStatus(); !ok || !status.IsOK() {
		t.Fatalf("terminal status = %v, %v", status, ok)
	}
	if !sawFinal {
		t.Fatal("the message sent after SupersedeRequests never arrived")
	}
}

func TestSupersedingOlderGroupsKeepsTheNewGroupsMessagesThatWereSentBeforeIt(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerMessageStreamService)
	channel := dialNative(t, pki, listener)

	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	call, err := BidirectionalStreaming[*testMessage, *testMessage](ctx, channel, droppableChatPath, newTestMessage, bothDroppable)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = call.Close() }()
	if err := call.Send(&testMessage{Value: "first"}); err != nil {
		t.Fatal(err)
	}
	if _, err := call.Recv(); err != nil {
		t.Fatal(err)
	}
	// Large messages of group 1, so that some are still being written, then
	// the first message of group 2, which the supersede must leave alone
	// however far along it is.
	stale := strings.Repeat("x", 64<<10)
	for range 10 {
		if err := call.SendWithOptions(&testMessage{Value: stale}, MessageOptions{Group: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := call.SendWithOptions(&testMessage{Value: "key"}, MessageOptions{Group: 2}); err != nil {
		t.Fatal(err)
	}
	call.SupersedeRequests(BeforeGroup(2))
	if err := call.CloseSend(); err != nil {
		t.Fatal(err)
	}
	sawKey := false
	for {
		reply, err := call.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		if reply.Value == "KEY" {
			sawKey = true
		}
	}
	if status, ok := call.TerminalStatus(); !ok || !status.IsOK() {
		t.Fatalf("terminal status = %v, %v", status, ok)
	}
	if !sawKey {
		t.Fatal("the message of the newer group, sent before the supersede, never arrived")
	}
}

// chat2 is chat for the method at path.
func chat2(t *testing.T, transport Transport, path string, messages []string, options ...CallOption) Metadata {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	call, err := BidirectionalStreaming[*testMessage, *testMessage](ctx, transport, path, newTestMessage, options...)
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	defer func() { _ = call.Close() }()
	for _, message := range messages {
		if err := call.Send(&testMessage{Value: message}); err != nil {
			t.Fatalf("Send: %v", err)
		}
		reply, err := call.Recv()
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		if want := strings.ToUpper(message); reply.Value != want {
			t.Fatalf("reply = %.20q, want %.20q", reply.Value, want)
		}
	}
	if err := call.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := call.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("Recv at the end = %v, want io.EOF", err)
	}
	status, ok := call.TerminalStatus()
	if !ok || !status.IsOK() {
		t.Fatalf("terminal status = %v, %v", status, ok)
	}
	return status.Metadata
}

// rawCall opens a call on a raw native connection with a flow that asks for
// message streams, and returns its stream and the reader of its response.
func rawCall(t *testing.T, conn *quic.Conn, path string, kind RPCKind, flow uint64) (*quic.Stream, *frameReader) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	writeTestRequestFrame(t, stream, &wireRequest{Method: path, Kind: kind, DatagramFlow: flow, MessageStreams: true})
	return stream, newFrameReader(stream, DefaultMaxFrameSize, -1)
}

// readUntilStatus reads the response frames to the STATUS, which it returns.
func readUntilStatus(t *testing.T, reader *frameReader) *Status {
	t.Helper()
	for {
		next, err := reader.next()
		if err != nil {
			t.Fatalf("the response ended without a STATUS: %v", err)
		}
		if next.typ == frameTypeStatus {
			status, err := decodeStatus(next.payload)
			if err != nil {
				t.Fatal(err)
			}
			return status
		}
	}
}

// waitForStop writes to a stream until the peer stops it, and returns the code.
func waitForStop(t *testing.T, stream *quic.SendStream, what string) quic.StreamErrorCode {
	t.Helper()
	deadline := time.Now().Add(rpcTestTimeout)
	for time.Now().Before(deadline) {
		if _, err := stream.Write([]byte{0}); err != nil {
			if streamErr, ok := errors.AsType[*quic.StreamError](err); ok && streamErr.Remote {
				return streamErr.ErrorCode
			}
			t.Fatalf("%s: write failed with %v, not a STOP_SENDING", what, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("%s was not stopped", what)
	return 0
}

func TestServerAnswersMessageStreamsAndStopsStreamsOfNoCallWithCode1(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerMessageStreamService)
	conn := rawNativeConn(t, pki, listener)
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()

	// Even before any call, streams of an unknown type are stopped.
	grease, err := conn.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := grease.Write(quicvarint.Append(quicvarint.Append(nil, 0x1f*5+0x21), 7)); err != nil {
		t.Fatal(err)
	}
	if code := waitForStop(t, grease, "a stream of an unknown type"); code != streamErrorCancelled {
		t.Fatalf("STOP_SENDING code = %d, want 1", code)
	}

	const flow = 7
	call, reader := rawCall(t, conn, droppableChatPath, RPCKindBidirectionalStreaming, flow)
	next, err := reader.next()
	if err != nil || next.typ != frameTypeAnswer {
		t.Fatalf("first frame = %v, %v; want ANSWER", next.typ, err)
	}
	if answer, err := decodeAnswer(next.payload); err != nil || !answer.MessageStreams {
		t.Fatalf("answer = %+v, %v; want message_streams", answer, err)
	}

	for name, prefix := range map[string][]byte{
		"flow 0":          appendMessageStreamPrefix(nil, 0),
		"an unknown flow": appendMessageStreamPrefix(nil, 99),
	} {
		stream, err := conn.OpenUniStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Write(prefix); err != nil {
			t.Fatal(err)
		}
		if code := waitForStop(t, stream, name); code != streamErrorCancelled {
			t.Fatalf("%s: STOP_SENDING code = %d, want 1", name, code)
		}
	}

	// A request message stream of the call is delivered, and the call goes on.
	stream, err := conn.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write(appendMessageStream(nil, flow, rawMessage(mustMarshal(t, &testMessage{Value: "hello"})))); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	// Its count reaches the server before the stream does: the call waits.
	if _, err := call.Write(appendStreamCountFrame(nil, 1)); err != nil {
		t.Fatal(err)
	}
	if err := call.Close(); err != nil {
		t.Fatal(err)
	}
	status := readUntilStatus(t, reader)
	if !status.IsOK() || string(status.Metadata[receivedTrailer]) != "1" || string(status.Metadata[streamsTrailer]) != "1" {
		t.Fatalf("status = %v %v; want OK with one request, on a message stream", status, status.Metadata)
	}
	// The response was sent on a message stream of the same flow, and counted.
	if got := reader.streamCount(); got != 1 {
		t.Fatalf("the response STREAM_COUNT = %d, want 1", got)
	}
	response, err := conn.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(response)
	if err != nil {
		t.Fatal(err)
	}
	id, message, _, err := decodeMessageStream(data, DefaultMaxFrameSize, -1, nil)
	if err != nil || id != flow || string(message.payload) != "\x0a\x05HELLO" {
		t.Fatalf("response stream = flow %d %q, %v", id, message.payload, err)
	}
}

func TestACallThatDidNotAskForMessageStreamsGetsNoAnswerAndItsMessageStreamsAreStopped(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerMessageStreamService)
	conn := rawNativeConn(t, pki, listener)
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()

	const flow = 9
	call, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	writeTestRequestFrame(t, call, &wireRequest{Method: droppableChatPath, Kind: RPCKindBidirectionalStreaming, DatagramFlow: flow})
	reader := newFrameReader(call, DefaultMaxFrameSize, -1)

	// The call has a flow, but its REQUEST left message_streams unset: a
	// message stream for it is stopped.
	stream, err := conn.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write(messageStreamOf(flow, "hello")); err != nil {
		t.Fatal(err)
	}
	if code := waitForStop(t, stream, "a message stream the call did not negotiate"); code != streamErrorCancelled {
		t.Fatalf("STOP_SENDING code = %d, want 1", code)
	}
	if err := call.Close(); err != nil {
		t.Fatal(err)
	}
	// No ANSWER comes before the STATUS, and no request arrived.
	for {
		next, err := reader.next()
		if err != nil {
			t.Fatalf("the response ended without a STATUS: %v", err)
		}
		if next.typ == frameTypeAnswer {
			t.Fatal("the server answered message_streams to a REQUEST that did not ask for them")
		}
		if next.typ != frameTypeStatus {
			continue
		}
		status, err := decodeStatus(next.payload)
		if err != nil {
			t.Fatal(err)
		}
		if !status.IsOK() || string(status.Metadata[receivedTrailer]) != "0" {
			t.Fatalf("status = %v %v; want OK with no request", status, status.Metadata)
		}
		return
	}
}

// TestAServerSendsToAPeerWithoutDatagramsOnMessageStreamsOnly runs a call with
// unreliable responses from a client that advertised no datagrams: the server
// does not try datagrams, and the responses come on message streams.
func TestAServerSendsToAPeerWithoutDatagramsOnMessageStreamsOnly(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerMessageStreamService)
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	tlsConfig := pki.client.Clone()
	tlsConfig.NextProtos = []string{ALPN}
	conn, err := quic.DialAddr(ctx, listener.Addr().String(), tlsConfig, withTestHandshakeTimeout(&quic.Config{}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.CloseWithError(0, "") })
	if peerSupportsDatagrams(conn) != conn.ConnectionState().SupportsDatagrams.Remote {
		t.Fatal("peerSupportsDatagrams disagrees with the connection state")
	}

	const flow = 4
	call, reader := rawCall(t, conn, unreliableChatPath, RPCKindBidirectionalStreaming, flow)
	if _, err := call.Write(rawMessage(mustMarshal(t, &testMessage{Value: "hi"})).frame); err != nil {
		t.Fatal(err)
	}
	if err := call.Close(); err != nil {
		t.Fatal(err)
	}
	if status := readUntilStatus(t, reader); !status.IsOK() {
		t.Fatalf("status = %v", status)
	}
	if got := reader.datagramCount(); got != 0 {
		t.Fatalf("DATAGRAM_COUNT = %d, want none: the client takes no datagrams", got)
	}
	if got := reader.streamCount(); got != 1 {
		t.Fatalf("STREAM_COUNT = %d, want the response on a message stream", got)
	}
	stream, err := conn.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	if id, message, _, err := decodeMessageStream(data, DefaultMaxFrameSize, -1, nil); err != nil || id != flow || string(message.payload) != "\x0a\x02HI" {
		t.Fatalf("response stream = flow %d %q, %v", id, message.payload, err)
	}
}

func TestARequestMessageStreamThatBreaksTheProtocolFailsTheCallWithInvalidArgument(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerMessageStreamService)
	conn := rawNativeConn(t, pki, listener)
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()

	const flow = 3
	_, reader := rawCall(t, conn, droppableChatPath, RPCKindBidirectionalStreaming, flow)
	if next, err := reader.next(); err != nil || next.typ != frameTypeAnswer {
		t.Fatalf("first frame = %v, %v; want ANSWER", next.typ, err)
	}
	stream, err := conn.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	two := bytes.Join([][]byte{messageStreamOf(flow, "a"), rawMessage([]byte("b")).frame}, nil)
	if _, err := stream.Write(two); err != nil {
		t.Fatal(err)
	}
	_ = stream.Close()
	if status := readUntilStatus(t, reader); status.Code != CodeInvalidArgument {
		t.Fatalf("status = %v, want InvalidArgument", status)
	}
}

func TestSupersedeResetsTheResponseStreamsBeingWrittenAndTheCountLeavesThemOut(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerMessageStreamService)
	// A stream receive window smaller than an old message keeps the old
	// messages' streams being written until the client reads them.
	conn := rawNativeConnWith(t, pki, listener, &quic.Config{
		EnableDatagrams:                true,
		InitialStreamReceiveWindow:     1 << 10,
		MaxStreamReceiveWindow:         1 << 10,
		InitialConnectionReceiveWindow: 1 << 20,
		MaxConnectionReceiveWindow:     1 << 20,
	})
	// The raw client reads no message stream before the response ended, so the
	// server's resets are all in by the time it looks.
	reader := callSuperseding(t, conn, droppableSupersedePath)
	checkSuperseded(t, conn, reader)
}

// droppableSupersedeSentPath is a DroppableSupersede whose old messages are
// larger than QUIC's initial congestion window together.
const droppableSupersedeSentPath = "/example.Greeter/DroppableSupersedeSent"

// TestSupersedeResetsTheResponseStreamsQUICHasNotSent checks that a message
// stream stays abandonable while its message waits behind the congestion
// window, not only while it waits for flow control credit: the peer's windows
// take every old message here, but it receives nothing until the handler
// superseded them, so QUIC can send no more than its initial congestion window.
func TestSupersedeResetsTheResponseStreamsQUICHasNotSent(t *testing.T) {
	pki := newTestPKI(t)
	superseded := make(chan struct{})
	listener := startTestListenerWith(t, pki, nil, func(server *Server) {
		RegisterServerStreaming(server, droppableSupersedeSentPath, newTestMessage,
			func(ctx context.Context, _ *testMessage) (MessageStream[*testMessage], error) {
				return &supersedingStream{ctx: ctx, size: 64 << 10, superseded: superseded}, nil
			}, RouteDelivery(MethodDelivery{Responses: DeliveryDroppable}))
	})
	conn, link := dialLossy(t, pki, listener.Addr())
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()

	link.deaf.Store(true)
	reader := callSuperseding(t, conn, droppableSupersedeSentPath)
	select {
	case <-superseded:
	case <-ctx.Done():
		t.Fatal("the handler never superseded its old messages")
	}
	link.deaf.Store(false)
	checkSuperseded(t, conn, reader)
}

// TestNativeQUICMessageStreamsQueueOnlyWhatFitsInAPacket pins what the native
// QUIC message streams rely on: tryWrite queues a write of up to
// quicQueuedWrite bytes and refuses a larger one, which quic-go's Write holds
// until it has sent it, so that a large message waiting behind the congestion
// window is still being written and supersede can reset it.
func TestNativeQUICMessageStreamsQueueOnlyWhatFitsInAPacket(t *testing.T) {
	pki := newTestPKI(t)
	listener := startTestListenerWith(t, pki, nil, registerMessageStreamService)
	conn, link := dialLossy(t, pki, listener.Addr())
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	open := func() quicUniSend {
		t.Helper()
		stream, err := conn.OpenUniStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { stream.CancelWrite(streamErrorCancelled) })
		return quicUniSend{stream}
	}

	if open().tryWrite(make([]byte, quicQueuedWrite+1)) {
		t.Fatalf("tryWrite queued %d bytes, more than fit in a packet", quicQueuedWrite+1)
	}
	if !open().tryWrite(make([]byte, quicQueuedWrite)) {
		t.Fatalf("tryWrite refused %d bytes", quicQueuedWrite)
	}

	// The peer hears nothing, so QUIC can send no more than its initial
	// congestion window, a few dozen packets, and Write holds the rest. The
	// write is smaller than the server's stream receive window, a frame of
	// DefaultMaxFrameSize, so flow control is not what holds it.
	link.deaf.Store(true)
	stream := open()
	written := make(chan error, 1)
	go func() {
		_, err := stream.Write(make([]byte, 256<<10))
		written <- err
	}()
	// A Write that returns at all while the peer hears nothing took data that
	// QUIC had not sent. 200 ms is only how long the test watches for that: a
	// Write that returned later would pass.
	select {
	case err := <-written:
		t.Fatalf("Write of 256 KiB returned (%v) while the peer heard nothing, so QUIC took it without sending it", err)
	case <-time.After(200 * time.Millisecond):
	}
	link.deaf.Store(false)
	select {
	case err := <-written:
		// The server stops a stream that belongs to no call, which may beat
		// the end of the write.
		if _, stopped := errors.AsType[*quic.StreamError](err); err != nil && !stopped {
			t.Fatalf("Write failed with %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Write never returned once the peer heard again")
	}
}

// TestQUICWriteLeavesItsBufferToTheCaller pins what writeSlow relies on when it
// puts a message stream's buffer back in messageStreamBuffers as soon as
// quic-go's Write returned: QUIC no longer reads the buffer, even to
// retransmit what was lost or after the stream was abandoned in the middle of
// the write. The client loses every packet it sends during the write, then
// overwrites the buffer, so the peer receives what QUIC copied and nothing
// written afterwards.
func TestQUICWriteLeavesItsBufferToTheCaller(t *testing.T) {
	for _, tc := range []struct {
		name string
		// size is what the client writes: less than QUIC's initial congestion
		// window, so that Write returns while every packet is lost, or more, so
		// that it waits until the stream is abandoned.
		size    int
		abandon bool
	}{
		{name: "after a write that QUIC sent", size: 16 << 10},
		{name: "after a write abandoned in the middle", size: 256 << 10, abandon: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pki := newTestPKI(t)
			tlsConfig := pki.server.Clone()
			tlsConfig.NextProtos = []string{ALPN}
			listener, err := quic.ListenAddr("127.0.0.1:0", tlsConfig, withTestHandshakeTimeout(nil))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = listener.Close() })
			conn, link := dialLossy(t, pki, listener.Addr())
			ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
			defer cancel()
			peer, err := listener.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = peer.CloseWithError(0, "") })

			link.mute.Store(true)
			stream, err := conn.OpenUniStreamSync(ctx)
			if err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, tc.size)
			written := make(chan error, 1)
			go func() {
				_, err := stream.Write(buf)
				written <- err
			}()
			if tc.abandon {
				select {
				case err := <-written:
					t.Fatalf("Write of %d bytes returned (%v) while every packet was lost", tc.size, err)
				case <-time.After(50 * time.Millisecond):
				}
				stream.CancelWrite(streamErrorCancelled)
			}
			select {
			case err := <-written:
				if (err != nil) != tc.abandon {
					t.Fatalf("Write returned %v", err)
				}
			case <-ctx.Done():
				t.Fatal("Write never returned")
			}
			for i := range buf {
				buf[i] = 0xff
			}
			if !tc.abandon {
				if err := stream.Close(); err != nil {
					t.Fatal(err)
				}
			}
			link.mute.Store(false)

			received, err := peer.AcceptUniStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(received)
			if tc.abandon {
				if _, reset := errors.AsType[*quic.StreamError](err); !reset {
					t.Fatalf("read of the abandoned stream ended with %v, want its reset", err)
				}
			} else if err != nil || len(data) != tc.size {
				t.Fatalf("read %d of %d bytes: %v", len(data), tc.size, err)
			}
			if i := bytes.IndexByte(data, 0xff); i >= 0 {
				t.Fatalf("byte %d arrived as it was overwritten after Write returned", i)
			}
		})
	}
}

// dialLossy dials addr over native QUIC through a lossyPacketConn, with
// receive windows large enough that flow control holds no message stream of
// these tests back.
func dialLossy(t *testing.T, pki testPKI, addr net.Addr) (*quic.Conn, *lossyPacketConn) {
	t.Helper()
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = udp.Close() })
	link := &lossyPacketConn{PacketConn: udp, udp: udp}
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	tlsConfig := pki.client.Clone()
	tlsConfig.NextProtos = []string{ALPN}
	conn, err := quic.Dial(ctx, link, addr, tlsConfig, withTestHandshakeTimeout(&quic.Config{
		EnableDatagrams:                true,
		InitialStreamReceiveWindow:     4 << 20,
		MaxStreamReceiveWindow:         4 << 20,
		InitialConnectionReceiveWindow: 16 << 20,
		MaxConnectionReceiveWindow:     16 << 20,
	}))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.CloseWithError(0, "") })
	return conn, link
}

// lossyPacketConn drops every packet it receives while deaf is set, and every
// packet it sends while mute is set, as a link that lost them would. It hides
// the methods of *net.UDPConn that quic-go would read and write with instead
// of ReadFrom and WriteTo, but sizes the socket's buffers as quic-go asks.
type lossyPacketConn struct {
	net.PacketConn
	udp  *net.UDPConn
	deaf atomic.Bool
	mute atomic.Bool
}

func (c *lossyPacketConn) SetReadBuffer(bytes int) error  { return c.udp.SetReadBuffer(bytes) }
func (c *lossyPacketConn) SetWriteBuffer(bytes int) error { return c.udp.SetWriteBuffer(bytes) }

func (c *lossyPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	for {
		n, addr, err := c.PacketConn.ReadFrom(p)
		if err != nil || !c.deaf.Load() {
			return n, addr, err
		}
	}
}

func (c *lossyPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	if c.mute.Load() {
		return len(p), nil
	}
	return c.PacketConn.WriteTo(p, addr)
}

// callSuperseding calls path, a server-streaming method that supersedes the
// three old messages it sent and then sends "new" (see supersedingStream), on
// conn, and returns the reader of its call stream.
func callSuperseding(t *testing.T, conn *quic.Conn, path string) *frameReader {
	t.Helper()
	call, reader := rawCall(t, conn, path, RPCKindServerStreaming, 2)
	if _, err := call.Write(rawMessage(mustMarshal(t, &testMessage{})).frame); err != nil {
		t.Fatal(err)
	}
	if err := call.Close(); err != nil {
		t.Fatal(err)
	}
	return reader
}

// checkSuperseded checks that the call of callSuperseding succeeded, that its
// STREAM_COUNT left out the three old messages, and that of its four message
// streams the old ones were reset with code 1 and only "new" was delivered.
func checkSuperseded(t *testing.T, conn *quic.Conn, reader *frameReader) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	if status := readUntilStatus(t, reader); !status.IsOK() {
		t.Fatalf("status = %v", status)
	}
	if got := reader.streamCount(); got != 1 {
		t.Fatalf("STREAM_COUNT = %d, want 1: the superseded streams are not counted", got)
	}
	var delivered, reset []string
	for range 4 {
		stream, err := conn.AcceptUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(stream)
		if err != nil {
			streamErr, ok := errors.AsType[*quic.StreamError](err)
			if !ok || streamErr.ErrorCode != streamErrorCancelled {
				t.Fatalf("stream failed with %v, want a reset with code 1", err)
			}
			reset = append(reset, "")
			continue
		}
		_, message, _, err := decodeMessageStream(data, DefaultMaxFrameSize, -1, nil)
		if err != nil {
			t.Fatal(err)
		}
		var reply testMessage
		if err := unmarshalMessage(message.payload, &reply); err != nil {
			t.Fatal(err)
		}
		delivered = append(delivered, reply.Value)
	}
	if len(delivered) != 1 || delivered[0] != "new" || len(reset) != 3 {
		t.Fatalf("delivered %q and reset %d streams; want only \"new\" delivered and the three old ones reset", delivered, len(reset))
	}
}
