package trevrpc

import (
	"context"
	"sync"
	"testing"
)

const transportKindMethod = "/example.Transport/Kind"

// transportKindRecorder records the transports the authorizer sees.
type transportKindRecorder struct {
	mu         sync.Mutex
	authorized []TransportKind
}

func (r *transportKindRecorder) Authorize(ctx context.Context, info HandlerContext) (context.Context, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.authorized = append(r.authorized, info.Transport)
	return ctx, nil
}

func (r *transportKindRecorder) lastAuthorized() TransportKind {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.authorized[len(r.authorized)-1]
}

func TestHandlersAndAuthorizersSeeTheTransport(t *testing.T) {
	pki := newTestPKI(t)
	recorder := &transportKindRecorder{}
	server := NewServer()
	options := server.Options()
	options.EnableHTTP = true
	options.EnableWebTransport = true
	options.WebTransportAdmission = func(AdmissionRequest) bool { return true }
	server.SetOptions(options)
	server.SetAuthorizer(recorder)
	RegisterUnary(server, transportKindMethod, newTestMessage, func(ctx context.Context, _ *testMessage) (*testMessage, error) {
		info, _ := HandlerContextFromContext(ctx)
		return &testMessage{Value: string(info.Transport)}, nil
	})
	listener := serveTestListener(t, server, ListenOptions{TLSConfig: pki.server})

	for _, transport := range testTransports {
		t.Run(transport.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
			defer cancel()
			response, err := Unary(ctx, transport.dial(t, pki, listener), transportKindMethod, &testMessage{}, newTestMessage)
			if err != nil {
				t.Fatalf("call: %v", err)
			}
			if got := TransportKind(response.Value); got != transport.kind {
				t.Errorf("handler saw %q, want %q", got, transport.kind)
			}
			if got := recorder.lastAuthorized(); got != transport.kind {
				t.Errorf("authorizer saw %q, want %q", got, transport.kind)
			}
		})
	}
}

func TestChannelReportsTheTransportTheServerSees(t *testing.T) {
	pki := newTestPKI(t)
	server := NewServer()
	RegisterUnary(server, transportKindMethod, newTestMessage, func(ctx context.Context, _ *testMessage) (*testMessage, error) {
		info, _ := HandlerContextFromContext(ctx)
		return &testMessage{Value: string(info.Transport)}, nil
	})
	listener := serveTestListener(t, server, ListenOptions{TLSConfig: pki.server})

	for policy, want := range map[TransportPolicy]TransportKind{TransportQUICOnly: TransportQUIC, TransportTCPOnly: TransportQMux} {
		t.Run(string(want), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
			defer cancel()
			channel, err := testDial(ctx, listener.Addr().String(), DialOptions{TLSConfig: pki.client, Transport: policy, TCPAddr: listener.TCPAddr().String()})
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			defer func() { _ = channel.Close() }()
			response, err := Unary(ctx, channel, transportKindMethod, &testMessage{}, newTestMessage)
			if err != nil {
				t.Fatalf("call: %v", err)
			}
			if got, reported := TransportKind(response.Value), channel.Transport(); got != want || reported != want {
				t.Errorf("server saw %q and the channel reports %q, want %q", got, reported, want)
			}
		})
	}
}

func TestTransportKindTCPFallback(t *testing.T) {
	for kind, want := range map[TransportKind]bool{
		TransportQUIC:         false,
		TransportHTTP3:        false,
		TransportWebTransport: false,
		TransportQMux:         true,
		TransportHTTP2:        true,
		TransportWebSocket:    true,
		"":                    false,
	} {
		if got := kind.TCPFallback(); got != want {
			t.Errorf("TransportKind(%q).TCPFallback() = %v, want %v", kind, got, want)
		}
	}
}

func TestMetricsEventsCarryTheTransport(t *testing.T) {
	pki := newTestPKI(t)
	metrics := &recordingMetrics{}
	server := NewServer()
	options := server.Options()
	options.EnableHTTP = true
	options.EnableWebTransport = true
	options.WebTransportAdmission = func(AdmissionRequest) bool { return true }
	server.SetOptions(options)
	server.SetMetrics(metrics)
	RegisterUnary(server, transportKindMethod, newTestMessage, func(context.Context, *testMessage) (*testMessage, error) {
		return &testMessage{}, nil
	})
	listener := serveTestListener(t, server, ListenOptions{TLSConfig: pki.server})

	for _, transport := range testTransports {
		t.Run(transport.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
			defer cancel()
			if _, err := Unary(ctx, transport.dial(t, pki, listener), transportKindMethod, &testMessage{}, newTestMessage); err != nil {
				t.Fatalf("call: %v", err)
			}
			// The server records the end of a call after its response.
			var started []RPCStarted
			var finished []RPCFinished
			eventually(t, "the call's finish event", func() bool {
				started, finished = metrics.snapshot()
				return len(finished) == len(started) && len(finished) > 0
			})
			if got := started[len(started)-1].Transport; got != transport.kind {
				t.Errorf("RPCStarted.Transport = %q, want %q", got, transport.kind)
			}
			if got := finished[len(finished)-1].Transport; got != transport.kind {
				t.Errorf("RPCFinished.Transport = %q, want %q", got, transport.kind)
			}
		})
	}
}

// peerRequestStream is a stream whose peer reached the server over transport.
type peerRequestStream struct {
	*requestThenBlockingRPCStream
	transport TransportKind
}

func (s peerRequestStream) trevrpcPeer() callPeer { return callPeer{transport: s.transport} }

func TestMetricsEventsOfACallWithoutARequestCarryTheTransport(t *testing.T) {
	metrics := &recordingMetrics{}
	server := NewServer()
	options := DefaultServerOptions()
	options.DisableInitialRequestTimeout = true
	server.SetOptions(options)
	server.SetMetrics(metrics)
	// A MESSAGE frame where the REQUEST must come first.
	stream := peerRequestStream{newRequestThenBlockingRPCStream(appendFrameHeader(nil, frameTypeMessage, 0)), TransportHTTP2}
	handleRPCStream(context.Background(), nil, server, stream, nil, nil)

	started, finished := metrics.snapshot()
	if len(started) != 1 || len(finished) != 1 {
		t.Fatalf("got %d start and %d finish events, want 1 each", len(started), len(finished))
	}
	if finished[0].Code == CodeOK {
		t.Fatal("the call without a request succeeded")
	}
	if started[0].Transport != TransportHTTP2 || finished[0].Transport != TransportHTTP2 {
		t.Errorf("transports = %q, %q, want %q", started[0].Transport, finished[0].Transport, TransportHTTP2)
	}
}
