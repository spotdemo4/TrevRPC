package trevrpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"

	"trev.zip/llc/trevrpc/trevrpc-go/qmux"
)

// TestRequestPriority checks how a received RpcPriority reads: an absent
// urgency is 3, urgencies above 7 count as 7, unknown fields are skipped, and
// both decoders agree.
func TestRequestPriority(t *testing.T) {
	priority := func(fields ...[]byte) []byte {
		var inner []byte
		for _, field := range fields {
			inner = append(inner, field...)
		}
		b := protowire.AppendTag(nil, requestMethodField, protowire.BytesType)
		b = protowire.AppendString(b, "/svc/m")
		b = protowire.AppendTag(b, requestPriorityField, protowire.BytesType)
		return protowire.AppendBytes(b, inner)
	}
	urgency := func(v uint64) []byte {
		return protowire.AppendVarint(protowire.AppendTag(nil, priorityUrgencyField, protowire.VarintType), v)
	}
	incremental := func(v uint64) []byte {
		return protowire.AppendVarint(protowire.AppendTag(nil, priorityIncrementField, protowire.VarintType), v)
	}
	unknown := protowire.AppendString(protowire.AppendTag(nil, 9, protowire.BytesType), "x")
	tests := []struct {
		name    string
		payload []byte
		want    callPriority
		has     bool
	}{
		{"absent", []byte{0x0a, 0x06, '/', 's', 'v', 'c', '/', 'm'}, callPriority{}, false},
		{"empty", priority(), callPriority{Urgency: 3}, true},
		{"incremental only", priority(incremental(1)), callPriority{Urgency: 3, Incremental: true}, true},
		{"urgent", priority(urgency(0)), callPriority{Urgency: 0}, true},
		{"clamped", priority(urgency(200), incremental(1)), callPriority{Urgency: 7, Incremental: true}, true},
		{"unknown fields", priority(unknown, urgency(5), unknown), callPriority{Urgency: 5}, true},
		{"last urgency wins", priority(urgency(1), urgency(6)), callPriority{Urgency: 6}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var fast wireRequest
			if err := decodeRequest(tt.payload, &fast); err != nil {
				t.Fatal(err)
			}
			var reflective wireRequest
			if err := unmarshalMessage(tt.payload, &reflective); err != nil {
				t.Fatal(err)
			}
			for _, request := range []*wireRequest{&fast, &reflective} {
				if got, has := request.priority(); got != tt.want || has != tt.has {
					t.Fatalf("priority() = %+v, %v; want %+v, %v", got, has, tt.want, tt.has)
				}
			}
		})
	}
}

// TestRequestPriorityMerges checks that a second RpcPriority field merges
// into the first, as protobuf merges a message field that repeats.
func TestRequestPriorityMerges(t *testing.T) {
	first := newWireRequest("/svc/m")
	first.Priority = newCallPriority(6, false).wire()
	payload, err := appendRequestFrame(nil, first, DefaultMaxFrameSize)
	if err != nil {
		t.Fatal(err)
	}
	payload = payload[2:]
	payload = protowire.AppendTag(payload, requestPriorityField, protowire.BytesType)
	payload = protowire.AppendBytes(payload, protowire.AppendVarint(protowire.AppendTag(nil, priorityIncrementField, protowire.VarintType), 1))
	var request wireRequest
	if err := decodeRequest(payload, &request); err != nil {
		t.Fatal(err)
	}
	if got, _ := request.priority(); got != (callPriority{Urgency: 6, Incremental: true}) {
		t.Fatalf("priority() = %+v, want urgency 6, incremental", got)
	}
}

func TestNewCallPriorityClamps(t *testing.T) {
	if got := newCallPriority(9, true); got != (callPriority{Urgency: 7, Incremental: true}) {
		t.Fatalf("newCallPriority(9, true) = %+v", got)
	}
}

// prioritizedTestStream records the priorities a stream is given.
type prioritizedTestStream struct {
	*unaryTransportTestStream
	priorities []callPriority
}

func (s *prioritizedTestStream) setPriority(priority callPriority) {
	s.priorities = append(s.priorities, priority)
}

type prioritizedTestOpener struct{ stream *prioritizedTestStream }

func (o prioritizedTestOpener) openStream(context.Context) (clientStream, error) {
	return o.stream, nil
}

func TestClientGivesTheStreamTheCallPriority(t *testing.T) {
	for _, tt := range []struct {
		name    string
		options []CallOption
		want    []callPriority
	}{
		{"none", nil, nil},
		{"set", []CallOption{WithPriority(6, false)}, []callPriority{{Urgency: 6}}},
		{"clamped", []CallOption{WithPriority(200, true)}, []callPriority{{Urgency: 7, Incremental: true}}},
		{"last wins", []CallOption{WithPriority(6, false), WithPriority(1, true)}, []callPriority{{Urgency: 1, Incremental: true}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			config := applyCallOptions(tt.options)
			request, err := prepareClientRequest("/svc/m", RPCKindUnary, config, clientDeadline{}, time.Now)
			if err != nil {
				t.Fatal(err)
			}
			stream := &prioritizedTestStream{unaryTransportTestStream: newUnaryTransportTestStream(nil)}
			client := newStreamClient(prioritizedTestOpener{stream}, DefaultMaxFrameSize)
			if _, err := client.openStream(t.Context(), request); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(stream.priorities, tt.want) {
				t.Fatalf("stream priorities = %+v, want %+v", stream.priorities, tt.want)
			}
			// The REQUEST carries the priority the stream got.
			got, has := request.priority()
			if has != (tt.want != nil) || (has && got != tt.want[0]) {
				t.Fatalf("request priority = %+v, %v; want %+v", got, has, tt.want)
			}
		})
	}
}

// prioritizedServerTestStream is a server stream whose transport stream
// records the priorities it is given, or one without stream priorities when
// unprioritized is set.
type prioritizedServerTestStream struct {
	bytes.Buffer
	unprioritized bool
	transport     recordingRFC9218Stream
}

func (s *prioritizedServerTestStream) Close() error { return nil }

func (s *prioritizedServerTestStream) trevrpcPriorityStream() rfc9218Stream {
	if s.unprioritized {
		return nil
	}
	return &s.transport
}

func TestServerGivesTheResponseTheRequestOrRoutePriority(t *testing.T) {
	routeDefault := newCallPriority(5, true)
	for _, tt := range []struct {
		name     string
		request  *callPriority
		fallback *callPriority
		want     []callPriority
	}{
		{"neither", nil, nil, nil},
		{"request", &callPriority{Urgency: 1}, &routeDefault, []callPriority{{Urgency: 1}}},
		{"route default", nil, &routeDefault, []callPriority{routeDefault}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			request := newWireRequest("/svc/m")
			if tt.request != nil {
				request.Priority = tt.request.wire()
			}
			stream := &prioritizedServerTestStream{}
			prioritizeResponse(stream, request, tt.fallback)
			if got := stream.transport.priorities(); !slices.Equal(got, tt.want) {
				t.Fatalf("response priorities = %+v, want %+v", got, tt.want)
			}

			// A handler's change reaches the stream.
			ctx := contextWithHandlerContext(t.Context(), request)
			if err := SetResponsePriority(ctx, 9, false); err != nil {
				t.Fatal(err)
			}
			got := stream.transport.priorities()
			if last := got[len(got)-1]; last != (callPriority{Urgency: 7}) {
				t.Fatalf("priority after SetResponsePriority = %+v, want urgency 7", last)
			}
		})
	}
}

func TestSetResponsePriorityWithoutStreamPriorities(t *testing.T) {
	request := newWireRequest("/svc/m")
	request.Priority = newCallPriority(1, false).wire()
	prioritizeResponse(&prioritizedServerTestStream{unprioritized: true}, request, nil)
	prioritizeResponse(&bytesStream{}, request, nil)
	if err := SetResponsePriority(contextWithHandlerContext(t.Context(), request), 2, false); err != nil {
		t.Fatalf("SetResponsePriority = %v, want nil where it has no effect", err)
	}
	if err := SetResponsePriority(t.Context(), 2, false); !errors.Is(err, ErrNoHandlerContext) {
		t.Fatalf("SetResponsePriority outside a handler = %v, want ErrNoHandlerContext", err)
	}
	if err := SetResponsePriority(NewHandlerContext(t.Context(), HandlerContext{FullMethod: "/svc/m"}), 2, false); err != nil {
		t.Fatalf("SetResponsePriority in a NewHandlerContext context = %v, want nil", err)
	}
}

// TestRequestPriorityFromContext checks that a handler reads the priority its
// request carries, and nothing for a request without one, whatever the
// route's default, or outside a call.
func TestRequestPriorityFromContext(t *testing.T) {
	type got struct {
		urgency     uint8
		incremental bool
		ok          bool
	}
	read := func(ctx context.Context) got {
		urgency, incremental, ok := RequestPriority(ctx)
		return got{urgency, incremental, ok}
	}
	prioritized := newWireRequest("/svc/m")
	prioritized.Priority = newCallPriority(6, true).wire()
	if g := read(contextWithHandlerContext(t.Context(), prioritized)); g != (got{6, true, true}) {
		t.Errorf("RequestPriority = %+v, want urgency 6, incremental", g)
	}
	urgent := newWireRequest("/svc/m")
	urgent.Priority = newCallPriority(1, false).wire()
	if g := read(contextWithHandlerContext(t.Context(), urgent)); g != (got{1, false, true}) {
		t.Errorf("RequestPriority = %+v, want urgency 1, not incremental", g)
	}
	plain := newWireRequest("/svc/m")
	route := newCallPriority(6, false)
	prioritizeResponse(&prioritizedServerTestStream{}, plain, &route)
	if g := read(contextWithHandlerContext(t.Context(), plain)); g.ok {
		t.Errorf("RequestPriority without a request priority = %+v, want none despite the route default", g)
	}
	if g := read(NewHandlerContext(t.Context(), HandlerContext{FullMethod: "/svc/m"})); g.ok {
		t.Errorf("RequestPriority in a NewHandlerContext context = %+v, want none", g)
	}
	if g := read(t.Context()); g.ok {
		t.Errorf("RequestPriority outside a handler = %+v, want none", g)
	}
}

// bytesStream is a server stream of a transport without stream priorities.
type bytesStream struct{ bytes.Buffer }

func (*bytesStream) Close() error { return nil }

// TestPriorityReachesTheServerOnEveryTransport makes a call with a priority
// on every transport, and checks what the server saw: the priority on all of
// them, and on those whose stream it reaches, the transport stream that
// carries the response. A QMux stream's scheduler is read before and after
// the handler changes the priority.
func TestPriorityReachesTheServerOnEveryTransport(t *testing.T) {
	const method = "/trevrpc.test.Priority/Call"
	type seen struct {
		priority callPriority
		has      bool
		// stream is the type of the response's transport stream, "" for none.
		stream string
		// before and after are a QMux stream's priority before and after
		// SetResponsePriority.
		before, after string
	}
	calls := make(chan seen, 1)
	pki := newTestPKI(t)
	server := NewServer()
	options := server.Options()
	options.EnableHTTP = true
	options.EnableWebTransport = true
	admit := func(AdmissionRequest) bool { return true }
	options.HTTPAdmission = admit
	options.WebTransportAdmission = admit
	server.SetOptions(options)
	RegisterUnary(server, method, newTestMessage, func(ctx context.Context, request *testMessage) (*testMessage, error) {
		state := ctx.Value(handlerContextKey{}).(*callState)
		got := seen{}
		got.priority, got.has = state.request.priority()
		if stream := state.request.priorityStream; stream != nil {
			got.stream = fmt.Sprintf("%T", stream)
		}
		qmuxStream, isQMux := state.request.priorityStream.(*qmux.Stream)
		if isQMux {
			got.before = fmt.Sprint(qmuxStream.Priority())
		}
		if err := SetResponsePriority(ctx, 7, false); err != nil {
			return nil, err
		}
		if isQMux {
			got.after = fmt.Sprint(qmuxStream.Priority())
		}
		calls <- got
		return request, nil
	}, RoutePriority(4, false))
	listener := serveTestListener(t, server, ListenOptions{TLSConfig: pki.server})

	// The request's priority, then the handler's, on the QMux streams.
	qmuxSeen := seen{callPriority{Urgency: 6, Incremental: true}, true, "*qmux.Stream", "6 true", "7 false"}
	want := map[string]seen{
		"quic":      {callPriority{Urgency: 6, Incremental: true}, true, "*quic.Stream", "", ""},
		"qmux":      qmuxSeen,
		"websocket": qmuxSeen,
	}
	for _, transport := range testTransports {
		t.Run(transport.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), rpcTestTimeout)
			defer cancel()
			if _, err := Unary(ctx, transport.dial(t, pki, listener), method, &testMessage{Value: "x"}, newTestMessage, WithPriority(6, true)); err != nil {
				t.Fatal(err)
			}
			want, prioritized := want[transport.name]
			if !prioritized {
				want = seen{priority: callPriority{Urgency: 6, Incremental: true}, has: true}
			}
			if got := <-calls; got != want {
				t.Fatalf("server saw %+v, want %+v", got, want)
			}
		})
	}
}

// The client streams of transports with stream priorities take a call's.
var (
	_ prioritizedStream = quicClientStream{}
	_ prioritizedStream = qmuxClientStream{}
)

// recordingRFC9218Stream records the priorities it is given.
type recordingRFC9218Stream struct {
	urgencies    []int8
	incrementals []bool
}

func (s *recordingRFC9218Stream) SetPriority(urgency int8, incremental bool) {
	s.urgencies = append(s.urgencies, urgency)
	s.incrementals = append(s.incrementals, incremental)
}

// priorities returns what the stream was given, as call priorities.
func (s *recordingRFC9218Stream) priorities() []callPriority {
	var priorities []callPriority
	for i, urgency := range s.urgencies {
		priorities = append(priorities, callPriority{Urgency: uint8(urgency), Incremental: s.incrementals[i]})
	}
	return priorities
}

func TestSetStreamPriorityGivesTheUrgencyAndIncremental(t *testing.T) {
	stream := &recordingRFC9218Stream{}
	setStreamPriority(stream, newCallPriority(6, false))
	setStreamPriority(stream, newCallPriority(200, true))
	if want := []int8{6, 7}; !slices.Equal(stream.urgencies, want) {
		t.Fatalf("urgencies = %v, want %v", stream.urgencies, want)
	}
	if want := []bool{false, true}; !slices.Equal(stream.incrementals, want) {
		t.Fatalf("incrementals = %v, want %v", stream.incrementals, want)
	}
}

// TestQMuxStreamsTakeTheCallPriority gives the client and server streams of
// a real QMux session a call's priority, as the client and the server do,
// and reads back what each stream's scheduler got.
func TestQMuxStreamsTakeTheCallPriority(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	params := qmux.Parameters{
		InitialMaxData:                 1 << 20,
		InitialMaxStreamDataBidiLocal:  1 << 16,
		InitialMaxStreamDataBidiRemote: 1 << 16,
		InitialMaxStreamsBidi:          4,
		MaxRecordSize:                  1 << 14,
	}
	config := qmux.Config{Parameters: params}
	type opened struct {
		session *qmux.Session
		err     error
	}
	served := make(chan opened, 1)
	go func() {
		session, err := qmux.Open(t.Context(), qmux.NewStreamConn(serverConn, params.MaxRecordSize), qmux.RoleServer, config)
		served <- opened{session, err}
	}()
	client, err := qmux.Open(t.Context(), qmux.NewStreamConn(clientConn, params.MaxRecordSize), qmux.RoleClient, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.CloseWithError(0, "") })
	server := <-served
	if server.err != nil {
		t.Fatal(server.err)
	}
	t.Cleanup(func() { _ = server.session.CloseWithError(0, "") })

	stream, err := client.OpenStreamSync(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	qmuxClientStream{stream}.setPriority(newCallPriority(6, false))
	if urgency, incremental := stream.Priority(); urgency != 6 || incremental {
		t.Fatalf("client stream priority = %d, %v; want 6, false", urgency, incremental)
	}
	if _, err := stream.Write([]byte{0}); err != nil {
		t.Fatal(err)
	}
	accepted, err := server.session.AcceptStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	setStreamPriority(accepted, newCallPriority(1, true))
	if urgency, incremental := accepted.Priority(); urgency != 1 || !incremental {
		t.Fatalf("server stream priority = %d, %v; want 1, true", urgency, incremental)
	}
}
