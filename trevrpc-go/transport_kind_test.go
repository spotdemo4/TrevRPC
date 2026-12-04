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
