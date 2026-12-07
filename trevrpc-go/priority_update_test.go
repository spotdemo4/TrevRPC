package trevrpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"trev.zip/llc/trevrpc/trevrpc-go/qmux"
)

// contextBoundStream is a response stream that sends nothing until ctx ends.
type contextBoundStream struct{ ctx context.Context }

func (s contextBoundStream) Recv() (encodedMessage, error) {
	<-s.ctx.Done()
	return encodedMessage{}, s.ctx.Err()
}

func (contextBoundStream) Close() error { return nil }

// prioritizedBlockingStream is the request side of a call whose client holds
// back its FIN, on a transport with stream priorities that records what the
// server gives the response stream.
type prioritizedBlockingStream struct {
	*requestThenBlockingRPCStream
	mu        sync.Mutex
	transport recordingRFC9218Stream
}

func (s *prioritizedBlockingStream) trevrpcPriorityStream() rfc9218Stream { return s }

func (s *prioritizedBlockingStream) SetPriority(urgency int8, incremental bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.transport.SetPriority(urgency, incremental)
}

func (s *prioritizedBlockingStream) priorities() []callPriority {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.transport.priorities()
}

// waitForClientPriority waits until the client's latest PRIORITY_UPDATE on
// the call of ctx is want, woken by each update, and reports whether it came
// within rpcTestTimeout.
func waitForClientPriority(ctx context.Context, want callPriority) bool {
	state := ctx.Value(handlerContextKey{}).(*callState)
	timeout := time.NewTimer(rpcTestTimeout)
	defer timeout.Stop()
	for {
		// The channel is taken first, so an update between the check and the
		// wait still wakes it.
		changed := state.priority.changes()
		if got, ok := state.priority.clientUpdate(); ok && got == want {
			return true
		}
		select {
		case <-changed:
		case <-timeout.C:
			return false
		case <-ctx.Done():
			return false
		}
	}
}

// requestPriority returns what RequestPriority says of ctx, as a callPriority.
func requestPriority(ctx context.Context) (callPriority, bool) {
	urgency, incremental, ok := RequestPriority(ctx)
	return callPriority{Urgency: urgency, Incremental: incremental}, ok
}

// TestServerAppliesPriorityUpdatesOfAServerStream sends a server-streaming
// call that holds back its FIN and updates its priority after its message: the
// update reaches the response stream and RequestPriority, and a handler's
// later change replaces it.
func TestServerAppliesPriorityUpdatesOfAServerStream(t *testing.T) {
	server := NewServer()
	updated := newCallPriority(1, false)
	server.routeStreaming("/example.Greeter/Call", RPCKindServerStreaming, func(ctx context.Context, _ []byte, _ byteStream) (encodedStream, error) {
		eventually(t, "the client's priority update", func() bool {
			got, ok := requestPriority(ctx)
			return ok && got == updated
		})
		if err := SetResponsePriority(ctx, 5, true); err != nil {
			return nil, err
		}
		return rawResponse("response")
	})
	request := newWireRequest("/example.Greeter/Call")
	request.Kind = RPCKindServerStreaming
	request.Priority = newCallPriority(6, true).wire()
	input := appendPriorityUpdateFrame(finiteRequestBytes(t, request), updated)
	stream := &prioritizedBlockingStream{requestThenBlockingRPCStream: newRequestThenBlockingRPCStream(input)}

	handleRPCStream(context.Background(), nil, server, stream, nil, nil)

	frames := readTestFrames(t, stream.written.Bytes(), DefaultMaxFrameSize)
	if len(frames) != 2 || frames[1].Kind != frameTypeStatus || CodeFromUint32(frames[1].Status) != CodeOK {
		t.Fatalf("response frames = %#v, want a message and an OK STATUS", frames)
	}
	want := []callPriority{newCallPriority(6, true), updated, newCallPriority(5, true)}
	if got := stream.priorities(); !slices.Equal(got, want) {
		t.Fatalf("response stream priorities = %+v, want %+v", got, want)
	}
}

// TestServerAppliesPriorityUpdatesOfEveryKind sends updates where each kind of
// request may carry them: a unary request's before its FIN, and a streaming
// request's among its messages, which the handler receives without them.
func TestServerAppliesPriorityUpdatesOfEveryKind(t *testing.T) {
	first, second := newCallPriority(0, false), newCallPriority(6, true)
	t.Run("unary", func(t *testing.T) {
		server := NewServer()
		seen := make(chan callPriority, 1)
		routeBytes(server, "/example.Greeter/Call", func(ctx context.Context, body []byte) ([]byte, error) {
			got, _ := requestPriority(ctx)
			seen <- got
			return body, nil
		})
		request := newWireRequest("/example.Greeter/Call")
		input := appendPriorityUpdateFrame(finiteRequestBytes(t, request), first)
		input = appendPriorityUpdateFrame(input, second)
		stream := &countingRPCStream{reader: bytes.NewReader(input)}

		handleRPCStream(context.Background(), nil, server, stream, nil, nil)

		if got := <-seen; got != second {
			t.Fatalf("RequestPriority in the handler = %+v, want the last update %+v", got, second)
		}
		if frames := readTestFrames(t, stream.written.Bytes(), DefaultMaxFrameSize); len(frames) != 2 || CodeFromUint32(frames[1].Status) != CodeOK {
			t.Fatalf("response frames = %#v, want a message and an OK STATUS", frames)
		}
	})
	for _, kind := range []RPCKind{RPCKindClientStreaming, RPCKindBidirectionalStreaming} {
		t.Run(fmt.Sprintf("kind %d", kind), func(t *testing.T) {
			server := NewServer()
			type received struct {
				messages   []string
				priorities []callPriority
			}
			done := make(chan received, 1)
			server.routeStreaming("/example.Greeter/Call", kind, func(ctx context.Context, _ []byte, requests byteStream) (encodedStream, error) {
				var got received
				for {
					message, err := requests.Recv()
					if errors.Is(err, io.EOF) {
						break
					}
					if err != nil {
						return nil, err
					}
					priority, _ := requestPriority(ctx)
					got.messages = append(got.messages, string(message))
					got.priorities = append(got.priorities, priority)
				}
				done <- got
				return rawResponse("response")
			})
			request := newWireRequest("/example.Greeter/Call")
			request.Kind = kind
			input := appendPriorityUpdateFrame(testRequestBytes(t, request), first)
			input = append(input, rawMessage([]byte("a")).frame...)
			input = appendPriorityUpdateFrame(input, second)
			input = append(input, rawMessage([]byte("b")).frame...)
			stream := &countingRPCStream{reader: bytes.NewReader(input)}

			handleRPCStream(context.Background(), nil, server, stream, nil, nil)

			got := <-done
			if !slices.Equal(got.messages, []string{"a", "b"}) {
				t.Fatalf("handler received %q, want only the messages", got.messages)
			}
			// Each update is read before the message after it.
			if want := []callPriority{first, second}; !slices.Equal(got.priorities, want) {
				t.Fatalf("RequestPriority at each message = %+v, want %+v", got.priorities, want)
			}
		})
	}
}

// TestServerStreamingCallFailsOnTheRestOfItsRequest fails a server-streaming
// call that is already running when what follows its message breaks the
// grammar: a second message, or a PRIORITY_UPDATE that does not decode.
func TestServerStreamingCallFailsOnTheRestOfItsRequest(t *testing.T) {
	malformed := appendFrameHeader(nil, frameTypePriorityUpdate, 1)
	malformed = append(malformed, 0xff)
	for name, rest := range map[string][]byte{
		"second message":            rawMessage([]byte("trailing")).frame,
		"malformed PRIORITY_UPDATE": malformed,
	} {
		t.Run(name, func(t *testing.T) {
			server := NewServer()
			called := make(chan struct{}, 1)
			server.routeStreaming("/example.Greeter/Call", RPCKindServerStreaming, func(ctx context.Context, _ []byte, _ byteStream) (encodedStream, error) {
				called <- struct{}{}
				return contextBoundStream{ctx}, nil
			})
			request := newWireRequest("/example.Greeter/Call")
			request.Kind = RPCKindServerStreaming
			input := append(finiteRequestBytes(t, request), rest...)
			stream := newRequestThenBlockingRPCStream(input)

			handleRPCStream(context.Background(), nil, server, stream, nil, nil)

			select {
			case <-called:
			default:
				t.Fatal("the handler never ran")
			}
			requireStatusFrame(t, readTestFrames(t, stream.written.Bytes(), DefaultMaxFrameSize), CodeInvalidArgument)
		})
	}
}

// TestPriorityUpdatesReachTheServerOnEveryTransport holds back the FIN of a
// server-streaming call over each transport with raw streams, and updates its
// priority while the response is arriving: the handler sees the update, and on
// QMux the response stream's scheduler takes it. The client sends its FIN once
// the response ended.
func TestPriorityUpdatesReachTheServerOnEveryTransport(t *testing.T) {
	pki := newTestPKI(t)
	updated := newCallPriority(1, false)
	type seen struct {
		// updated says the update reached the handler in time.
		updated bool
		// qmux is the response stream's QMux priority, "" off QMux.
		qmux string
	}
	seenCh := make(chan seen, 1)
	listener := startTestListenerWith(t, pki, nil, func(server *Server) {
		server.routeStreaming(testPath("Watch"), RPCKindServerStreaming, func(ctx context.Context, _ []byte, _ byteStream) (encodedStream, error) {
			pipe := newMessagePipe[encodedMessage](ctx)
			go func() {
				// The first message tells the client the call runs.
				if err := pipe.Send(rawMessage([]byte("first"))); err != nil {
					return
				}
				// The test's goroutine reports a timeout, as seen.updated.
				got := seen{updated: waitForClientPriority(ctx, updated)}
				state := ctx.Value(handlerContextKey{}).(*callState)
				if stream, ok := state.request.priorityStream.(*qmux.Stream); ok {
					got.qmux = fmt.Sprint(stream.Priority())
				}
				seenCh <- got
				_ = pipe.Close()
			}()
			return pipe, nil
		})
	})
	want := map[string]seen{
		"quic":         {updated: true},
		"webtransport": {updated: true},
		"websocket":    {updated: true, qmux: "1 false"},
	}
	for name, openStream := range openRawTestStreams(t, pki, listener) {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), rpcTestTimeout)
			defer cancel()
			stream, err := openStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			request := newWireRequest(testPath("Watch"))
			request.Kind = RPCKindServerStreaming
			request.Priority = newCallPriority(6, true).wire()
			if _, err := stream.Write(finiteRequestBytes(t, request)); err != nil {
				t.Fatalf("write request: %v", err)
			}
			reader := newFrameReader(stream, DefaultMaxFrameSize, -1)
			if next, err := reader.next(); err != nil || next.typ != frameTypeMessage {
				t.Fatalf("first response frame = %v, %v; want a MESSAGE", next, err)
			}
			if _, err := stream.Write(appendPriorityUpdateFrame(nil, updated)); err != nil {
				t.Fatalf("write PRIORITY_UPDATE: %v", err)
			}
			if got := <-seenCh; got != want[name] {
				t.Fatalf("server saw %+v, want %+v", got, want[name])
			}
			next, err := reader.next()
			if err != nil || next.typ != frameTypeStatus {
				t.Fatalf("response frame = %v, %v; want STATUS", next, err)
			}
			if status, err := decodeTestFrame(next); err != nil || CodeFromUint32(status.Status) != CodeOK {
				t.Fatalf("STATUS = %+v, %v; want OK", status, err)
			}
			_ = stream.Close()
		})
	}
}

// TestResetOfAHeldRequestSideCancelsAServerStream resets the request side of a
// server-streaming call whose client held back its FIN, while the handler
// waits: the call ends as Cancelled.
func TestResetOfAHeldRequestSideCancelsAServerStream(t *testing.T) {
	pki := newTestPKI(t)
	running := make(chan struct{}, 1)
	var capture *finishedCapture
	listener := startTestListenerWith(t, pki, nil, func(server *Server) {
		capture = newFinishedCapture(server)
		server.routeStreaming(testPath("Watch"), RPCKindServerStreaming, func(ctx context.Context, _ []byte, _ byteStream) (encodedStream, error) {
			running <- struct{}{}
			return contextBoundStream{ctx}, nil
		})
	})
	for name, openStream := range openRawTestStreams(t, pki, listener) {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), rpcTestTimeout)
			defer cancel()
			stream, err := openStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			request := newWireRequest(testPath("Watch"))
			request.Kind = RPCKindServerStreaming
			if _, err := stream.Write(finiteRequestBytes(t, request)); err != nil {
				t.Fatalf("write request: %v", err)
			}
			select {
			case <-running:
			case <-ctx.Done():
				t.Fatal("the handler never ran")
			}
			stream.resetRequest(streamErrorCancelled)
			if event := capture.next(t); event.Code != CodeCancelled {
				t.Fatalf("finished %v with %v, want Cancelled", event.Code, event.Err)
			}
		})
	}
}

// TestClientPriorityChangesWakeWaiters checks the signal of the client's
// updates: each one closes the channel taken before it, and a call nobody
// waits on allocates none.
func TestClientPriorityChangesWakeWaiters(t *testing.T) {
	var priority responsePriority
	request := &wireRequest{}
	priority.update(request, newCallPriority(1, false))
	if priority.changed != nil {
		t.Fatal("an update without a waiter allocated a channel")
	}
	changed := priority.changes()
	select {
	case <-changed:
		t.Fatal("the channel was closed before an update")
	default:
	}
	priority.update(request, newCallPriority(2, true))
	select {
	case <-changed:
	default:
		t.Fatal("the update did not close the channel")
	}
	if got, _ := priority.clientUpdate(); got != newCallPriority(2, true) {
		t.Fatalf("client priority = %+v, want the update", got)
	}
}
