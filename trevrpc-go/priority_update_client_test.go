package trevrpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// priorityText is how the test handlers report a priority.
func priorityText(priority callPriority) string {
	return fmt.Sprintf("%d %v", priority.Urgency, priority.Incremental)
}

// handlerPriority is what RequestPriority says of ctx, as priorityText.
func handlerPriority(ctx context.Context) string {
	priority, _ := requestPriority(ctx)
	return priorityText(priority)
}

// TestSetPriorityReachesTheServerOnEveryTransport changes the priority of a
// call of every streaming kind while it runs, on every transport: the handler
// sees the change where the client sends it, and the call is unaffected on
// the ordinary HTTP mapping, where it does not.
func TestSetPriorityReachesTheServerOnEveryTransport(t *testing.T) {
	pki := newTestPKI(t)
	initial, updated := newCallPriority(5, true), newCallPriority(1, false)
	listener := startTestListenerWith(t, pki, nil, func(server *Server) {
		RegisterServerStreaming(server, testPath("Watch"), newTestMessage, func(ctx context.Context, request *testMessage) (MessageStream[*testMessage], error) {
			pipe := newMessagePipe[*testMessage](ctx)
			go func() {
				// The first message tells the client the call runs.
				if err := pipe.Send(&testMessage{Value: "first"}); err != nil {
					return
				}
				if request.Value == "wait" {
					// A timeout leaves the priority as it was, which the
					// test's goroutine reports.
					waitForClientPriority(ctx, updated)
				}
				_ = pipe.Send(&testMessage{Value: handlerPriority(ctx)})
				_ = pipe.Close()
			}()
			return pipe, nil
		})
		RegisterClientStreaming(server, testPath("Collect"), newTestMessage, func(ctx context.Context, requests MessageStream[*testMessage]) (*testMessage, error) {
			var seen []string
			for request, err := range Messages(requests) {
				if err != nil {
					return nil, err
				}
				seen = append(seen, request.Value+"="+handlerPriority(ctx))
			}
			return &testMessage{Value: strings.Join(seen, ",")}, nil
		})
		RegisterBidirectionalStreaming(server, testPath("Chat"), newTestMessage, func(ctx context.Context, requests MessageStream[*testMessage]) (MessageStream[*testMessage], error) {
			pipe := newMessagePipe[*testMessage](ctx)
			go func() {
				for request, err := range Messages(requests) {
					if err != nil {
						_ = pipe.CloseWithError(err)
						return
					}
					if err := pipe.Send(&testMessage{Value: request.Value + "=" + handlerPriority(ctx)}); err != nil {
						return
					}
				}
				_ = pipe.Close()
			}()
			return pipe, nil
		})
	})
	for _, transport := range testTransports {
		// The clients of the ordinary HTTP mapping send no updates.
		sends := transport.kind != TransportHTTP3 && transport.kind != TransportHTTP2
		want := initial
		if sends {
			want = updated
		}
		t.Run(transport.name, func(t *testing.T) {
			client := transport.dial(t, pki, listener)
			t.Run("server streaming", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), rpcTestTimeout)
				defer cancel()
				value := "nowait"
				if sends {
					value = "wait"
				}
				call, err := ServerStreaming(ctx, client, testPath("Watch"), &testMessage{Value: value}, newTestMessage,
					WithPriority(initial.Urgency, initial.Incremental), WithPriorityUpdates())
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = call.Close() }()
				if first, err := call.Recv(); err != nil || first.Value != "first" {
					t.Fatalf("first response = %v, %v; want first", first, err)
				}
				call.SetPriority(updated.Urgency, updated.Incremental)
				var got []string
				for response, err := range Messages(call) {
					if err != nil {
						t.Fatal(err)
					}
					got = append(got, response.Value)
				}
				if sends && !slices.Equal(got, []string{priorityText(updated)}) {
					t.Fatalf("handler saw %q, want the update", got)
				}
				// After the end the call has nothing to change.
				call.SetPriority(7, false)
			})
			t.Run("client streaming", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), rpcTestTimeout)
				defer cancel()
				call, err := ClientStreaming[*testMessage](ctx, client, testPath("Collect"), newTestMessage, WithPriority(initial.Urgency, initial.Incremental))
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = call.Close() }()
				// A change may come before the REQUEST went out.
				call.SetPriority(2, true)
				if err := call.Send(&testMessage{Value: "a"}); err != nil {
					t.Fatal(err)
				}
				call.SetPriority(updated.Urgency, updated.Incremental)
				if err := call.Send(&testMessage{Value: "b"}); err != nil {
					t.Fatal(err)
				}
				response, err := call.CloseAndRecv()
				if err != nil {
					t.Fatal(err)
				}
				// The second change goes out before b, but may go out before
				// a as well, since a may still be waiting to be written.
				seen := strings.Split(response.Value, ",")
				if len(seen) != 2 || seen[1] != "b="+priorityText(want) {
					t.Fatalf("handler saw %q, want b at %s", seen, priorityText(want))
				}
				if !sends && seen[0] != "a="+priorityText(initial) {
					t.Fatalf("handler saw %q, want a at %s", seen, priorityText(initial))
				}
			})
			t.Run("bidirectional", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), rpcTestTimeout)
				defer cancel()
				call, err := BidirectionalStreaming[*testMessage](ctx, client, testPath("Chat"), newTestMessage, WithPriority(initial.Urgency, initial.Incremental))
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = call.Close() }()
				exchange := func(value string) string {
					t.Helper()
					if err := call.Send(&testMessage{Value: value}); err != nil {
						t.Fatal(err)
					}
					response, err := call.Recv()
					if err != nil {
						t.Fatal(err)
					}
					return response.Value
				}
				if got := exchange("a"); got != "a="+priorityText(initial) {
					t.Fatalf("handler saw %q, want a at the initial priority", got)
				}
				call.SetPriority(updated.Urgency, updated.Incremental)
				if got := exchange("b"); got != "b="+priorityText(want) {
					t.Fatalf("handler saw %q, want b at %s", got, priorityText(want))
				}
				if err := call.CloseSend(); err != nil {
					t.Fatal(err)
				}
				// The request side is closed: the change goes nowhere.
				call.SetPriority(7, false)
				if response, err := call.Recv(); !errors.Is(err, io.EOF) {
					t.Fatalf("Recv after CloseSend = %v, %v; want io.EOF", response, err)
				}
			})
		})
	}
}

// writeSignallingStream is a unaryTransportTestStream whose writes may come
// from other goroutines: it takes them in turn and reports each on wrote.
type writeSignallingStream struct {
	*unaryTransportTestStream
	mu    sync.Mutex
	wrote chan []byte
}

func newWriteSignallingStream(response []byte) *writeSignallingStream {
	return &writeSignallingStream{unaryTransportTestStream: newUnaryTransportTestStream(response), wrote: make(chan []byte, 8)}
}

func (s *writeSignallingStream) Write(data []byte) (int, error) {
	s.mu.Lock()
	n, err := s.unaryTransportTestStream.Write(data)
	s.mu.Unlock()
	s.wrote <- bytes.Clone(data)
	return n, err
}

// fixedTestOpener opens stream for every call.
type fixedTestOpener struct{ stream clientStream }

func (o fixedTestOpener) openStream(context.Context) (clientStream, error) { return o.stream, nil }

// nextWrite returns the next write to stream, failing the test after
// rpcTestTimeout.
func nextWrite(t *testing.T, stream *writeSignallingStream) []byte {
	t.Helper()
	select {
	case data := <-stream.wrote:
		return data
	case <-time.After(rpcTestTimeout):
		t.Fatal("timed out waiting for a write")
		return nil
	}
}

// heldUpdates returns the priority updates of a server-streaming call.
func heldUpdates(t *testing.T, call ServerStreamingCall[*testMessage]) *priorityUpdates {
	t.Helper()
	updates := call.(*responseMessageStream[*testMessage]).inner.(*transportResponseStream).updates
	if updates == nil {
		t.Fatal("the call sends no priority updates")
	}
	return updates
}

// TestServerStreamingCallHoldsItsFINUntilTheStatus checks the request side of
// a server-streaming call with WithPriorityUpdates: it stays open after the
// message, carries the call's priority updates, and ends with a FIN once the
// STATUS was read.
func TestServerStreamingCallHoldsItsFINUntilTheStatus(t *testing.T) {
	stream := newWriteSignallingStream(encodeUnaryTestResponse(t))
	close(stream.eof)
	client := newStreamClient(fixedTestOpener{stream: stream}, DefaultMaxFrameSize)
	call, err := ServerStreaming(t.Context(), client, "/service/method", &testMessage{}, newTestMessage, WithPriorityUpdates())
	if err != nil {
		t.Fatal(err)
	}
	nextWrite(t, stream) // REQUEST and MESSAGE
	if _, err := call.Recv(); err != nil {
		t.Fatal(err)
	}
	if stream.sendClosed.Load() {
		t.Fatal("the request side was finished before the response ended")
	}
	call.SetPriority(9, true)
	if update, want := nextWrite(t, stream), appendPriorityUpdateFrame(nil, newCallPriority(7, true)); !bytes.Equal(update, want) {
		t.Fatalf("SetPriority wrote %x, want the PRIORITY_UPDATE %x", update, want)
	}
	// The goroutine that wrote the update is done with the stream.
	updates := heldUpdates(t, call)
	updates.writeMu.Lock()
	updates.writeMu.Unlock() //nolint:staticcheck // waits for the writer
	if response, err := call.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("Recv = %v, %v; want io.EOF after the STATUS", response, err)
	}
	if !stream.sendClosed.Load() || stream.cancelWrites.Load() != 0 {
		t.Fatalf("request side closed = %v, reset %d times; want a FIN after the STATUS", stream.sendClosed.Load(), stream.cancelWrites.Load())
	}
	call.SetPriority(0, false)
	select {
	case data := <-stream.wrote:
		t.Fatalf("SetPriority wrote %x after the call ended", data)
	default:
	}
}

// TestHeldRequestSideIsResetWhileAnUpdateIsWritten ends the response of a
// server-streaming call while an update is being written: the request side is
// reset, since the write may be blocked and leave half a frame.
func TestHeldRequestSideIsResetWhileAnUpdateIsWritten(t *testing.T) {
	updates, _, _ := recordingUpdates()
	updates.opened()
	updates.mu.Lock()
	updates.writing = true
	updates.mu.Unlock()
	ended, reset := false, false
	updates.finishHeld(func() error { ended = true; return nil }, func() { reset = true })
	if ended || !reset {
		t.Fatalf("finished = %v, reset = %v; want a reset", ended, reset)
	}
}

// TestClosedServerStreamingCallResetsItsHeldRequestSide closes a
// server-streaming call before its STATUS: the request side it held open is
// reset, not finished.
func TestClosedServerStreamingCallResetsItsHeldRequestSide(t *testing.T) {
	message, err := encodeMessage(&testMessage{Value: "one"})
	if err != nil {
		t.Fatal(err)
	}
	stream := newUnaryTransportTestStream(message.frame)
	client := newStreamClient(unaryTestOpener{stream: stream}, DefaultMaxFrameSize)
	call, err := ServerStreaming(t.Context(), client, "/service/method", &testMessage{}, newTestMessage, WithPriorityUpdates())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := call.Recv(); err != nil {
		t.Fatal(err)
	}
	_ = call.Close()
	if stream.sendClosed.Load() || stream.cancelWrites.Load() == 0 {
		t.Fatalf("request side closed = %v, reset %d times; want a reset", stream.sendClosed.Load(), stream.cancelWrites.Load())
	}
}

// TestUnaryAndHTTPCallsFinishTheirRequestRightAway checks the calls that
// send no updates: a unary call, a server-streaming call without
// WithPriorityUpdates, whose SetPriority does nothing, and one of a client of
// the ordinary HTTP mapping send their FIN with the message.
func TestUnaryAndHTTPCallsFinishTheirRequestRightAway(t *testing.T) {
	for name, start := range map[string]func(*streamClient) error{
		"unary": func(client *streamClient) error {
			_, err := Unary(t.Context(), client, "/service/method", &testMessage{}, newTestMessage)
			return err
		},
		"server streaming": func(client *streamClient) error {
			call, err := ServerStreaming(t.Context(), client, "/service/method", &testMessage{}, newTestMessage)
			if err == nil {
				call.SetPriority(1, false)
				_ = call.Close()
			}
			return err
		},
		"http server streaming": func(client *streamClient) error {
			client.priorityUpdates = false
			call, err := ServerStreaming(t.Context(), client, "/service/method", &testMessage{}, newTestMessage, WithPriorityUpdates())
			if err == nil {
				_ = call.Close()
			}
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			stream := newUnaryTransportTestStream(encodeUnaryTestResponse(t))
			close(stream.eof)
			if err := start(newStreamClient(unaryTestOpener{stream: stream}, DefaultMaxFrameSize)); err != nil {
				t.Fatal(err)
			}
			if !stream.sendClosed.Load() || stream.writes.Load() != 1 {
				t.Fatalf("request side closed = %v after %d writes; want it finished with the message, and nothing after", stream.sendClosed.Load(), stream.writes.Load())
			}
		})
	}
}

// recordingUpdates returns priority updates that record what they write and
// apply, and are open for writing.
func recordingUpdates() (updates *priorityUpdates, written func() []callPriority, applied func() []callPriority) {
	var mu sync.Mutex
	var writes, applies []callPriority
	updates = newPriorityUpdates(func(frame []byte) error {
		reader := newFrameReader(bytes.NewReader(frame), DefaultMaxFrameSize, -1)
		var got callPriority
		reader.priorityUpdate = func(priority callPriority) { got = priority }
		if _, err := reader.next(); !errors.Is(err, io.EOF) {
			return fmt.Errorf("not one PRIORITY_UPDATE: %w", err)
		}
		mu.Lock()
		defer mu.Unlock()
		writes = append(writes, got)
		return nil
	}, func(priority callPriority) {
		mu.Lock()
		defer mu.Unlock()
		applies = append(applies, priority)
	})
	record := func(list *[]callPriority) func() []callPriority {
		return func() []callPriority {
			mu.Lock()
			defer mu.Unlock()
			return slices.Clone(*list)
		}
	}
	return updates, record(&writes), record(&applies)
}

// TestPriorityUpdatesSendTheLatestAfterABusyWrite changes the priority twice
// while the request stream is busy: both changes apply locally at once, and
// one PRIORITY_UPDATE with the latest goes out after the write.
func TestPriorityUpdatesSendTheLatestAfterABusyWrite(t *testing.T) {
	updates, written, applied := recordingUpdates()
	updates.opened()
	first, second := newCallPriority(1, false), newCallPriority(2, true)

	updates.writeMu.Lock()
	updates.set(first)
	updates.set(second)
	if got := written(); len(got) != 0 {
		t.Fatalf("wrote %+v while the stream was busy", got)
	}
	updates.writeMu.Unlock()
	updates.flush()
	// A goroutine of set may have written it instead: it is done with it.
	updates.writeMu.Lock()
	updates.writeMu.Unlock() //nolint:staticcheck // waits for the writer

	if got, want := applied(), []callPriority{first, second}; !slices.Equal(got, want) {
		t.Fatalf("applied %+v, want %+v", got, want)
	}
	if got, want := written(), []callPriority{second}; !slices.Equal(got, want) {
		t.Fatalf("wrote %+v, want only the latest %+v", got, want)
	}
}

// TestPriorityUpdatesWaitForTheRequestAndStopAtTheEnd checks when updates go
// out: not before the REQUEST, right after it, and never after the end.
func TestPriorityUpdatesWaitForTheRequestAndStopAtTheEnd(t *testing.T) {
	updates, written, applied := recordingUpdates()
	early, late := newCallPriority(4, false), newCallPriority(6, true)

	updates.set(early)
	if got := written(); len(got) != 0 {
		t.Fatalf("wrote %+v before the REQUEST", got)
	}
	updates.opened()
	updates.flush()
	updates.writeMu.Lock()
	updates.writeMu.Unlock() //nolint:staticcheck // waits for set's goroutine
	if got, want := written(), []callPriority{early}; !slices.Equal(got, want) {
		t.Fatalf("wrote %+v after the REQUEST, want %+v", got, want)
	}

	updates.writeMu.Lock()
	updates.endLocked()
	updates.writeMu.Unlock()
	updates.set(late)
	if got, want := written(), []callPriority{early}; !slices.Equal(got, want) {
		t.Fatalf("wrote %+v after the end, want only %+v", got, want)
	}
	if got, want := applied(), []callPriority{early}; !slices.Equal(got, want) {
		t.Fatalf("applied %+v after the end, want only %+v", got, want)
	}
}

// TestClosedRequestsRefuseLaterChanges closes the requests while a change
// waits for the busy stream: later changes are refused, and the waiting one
// still goes out before the end.
func TestClosedRequestsRefuseLaterChanges(t *testing.T) {
	updates, written, applied := recordingUpdates()
	updates.opened()
	before, after := newCallPriority(2, false), newCallPriority(6, true)

	updates.writeMu.Lock()
	updates.set(before)
	updates.close()
	updates.set(after)
	updates.endLocked()
	updates.writeMu.Unlock()

	if got, want := written(), []callPriority{before}; !slices.Equal(got, want) {
		t.Fatalf("wrote %+v, want only the change before the close %+v", got, want)
	}
	if got, want := applied(), []callPriority{before}; !slices.Equal(got, want) {
		t.Fatalf("applied %+v, want only %+v", got, want)
	}
}

// gatedTestStream is a client stream whose writes after the first block until
// it is cancelled, and that records the priorities it is given.
type gatedTestStream struct {
	mu         sync.Mutex
	writes     int
	priorities []callPriority
	// blocked is closed when a write starts blocking.
	blocked    chan struct{}
	blockOnce  sync.Once
	gate       chan struct{}
	gateOnce   sync.Once
	cancelled  chan struct{}
	cancelOnce sync.Once
}

func newGatedTestStream() *gatedTestStream {
	return &gatedTestStream{blocked: make(chan struct{}), gate: make(chan struct{}), cancelled: make(chan struct{})}
}

func (s *gatedTestStream) Read([]byte) (int, error) {
	<-s.cancelled
	return 0, context.Canceled
}

func (s *gatedTestStream) Write(data []byte) (int, error) {
	s.mu.Lock()
	s.writes++
	first := s.writes == 1
	s.mu.Unlock()
	if !first {
		s.blockOnce.Do(func() { close(s.blocked) })
		<-s.gate
		return 0, context.Canceled
	}
	return len(data), nil
}

func (s *gatedTestStream) Close() error                    { return nil }
func (s *gatedTestStream) SetReadDeadline(time.Time) error { return nil }
func (s *gatedTestStream) cancelRead()                     { s.cancelOnce.Do(func() { close(s.cancelled) }) }
func (s *gatedTestStream) cancelWrite()                    { s.gateOnce.Do(func() { close(s.gate) }) }

func (s *gatedTestStream) setPriority(priority callPriority) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.priorities = append(s.priorities, priority)
}

// TestSetPriorityAfterCloseSendDoesNothing changes the priority of a
// bidirectional call after CloseSend, while its last message is still being
// written: the change is refused, not applied.
func TestSetPriorityAfterCloseSendDoesNothing(t *testing.T) {
	stream := newGatedTestStream()
	client := newStreamClient(fixedTestOpener{stream: stream}, DefaultMaxFrameSize)
	call, err := BidirectionalStreaming[*testMessage](t.Context(), client, "/service/method", newTestMessage)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = call.Close() }()
	if err := call.Send(&testMessage{Value: "a"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stream.blocked:
	case <-time.After(rpcTestTimeout):
		t.Fatal("timed out waiting for the message to be written")
	}
	if err := call.CloseSend(); err != nil {
		t.Fatal(err)
	}
	call.SetPriority(1, false)
	stream.mu.Lock()
	defer stream.mu.Unlock()
	if len(stream.priorities) != 0 {
		t.Fatalf("the stream took %+v after CloseSend, want nothing", stream.priorities)
	}
}
