package trevrpc

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

const connectionStatsMethod = "/example.Stats/Read"

// connectionStatsResponseSize is how big a response the handler sends when
// asked to, so the next call on the connection sees the bytes sent grow, and
// how big a request the channel test sends.
const connectionStatsResponseSize = 64 << 10

// connectionStatsRecorder records the stats the handler reads.
type connectionStatsRecorder struct {
	mu    sync.Mutex
	stats []ConnectionStats
}

func (r *connectionStatsRecorder) record(stats ConnectionStats) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stats = append(r.stats, stats)
}

func (r *connectionStatsRecorder) last() ConnectionStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats[len(r.stats)-1]
}

func TestHandlersReadTheConnectionStats(t *testing.T) {
	pki := newTestPKI(t)
	recorder := &connectionStatsRecorder{}
	server := NewServer()
	options := server.Options()
	options.EnableHTTP = true
	options.EnableWebTransport = true
	options.WebTransportAdmission = func(AdmissionRequest) bool { return true }
	server.SetOptions(options)
	RegisterUnary(server, connectionStatsMethod, newTestMessage, func(ctx context.Context, request *testMessage) (*testMessage, error) {
		info, _ := HandlerContextFromContext(ctx)
		recorder.record(info.ConnectionStats())
		if request.Value == "big" {
			return &testMessage{Value: strings.Repeat("x", connectionStatsResponseSize)}, nil
		}
		return &testMessage{}, nil
	})
	listener := serveTestListener(t, server, ListenOptions{TLSConfig: pki.server})

	for _, transport := range testTransports {
		t.Run(transport.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
			defer cancel()
			client := transport.dial(t, pki, listener)
			if _, err := Unary(ctx, client, connectionStatsMethod, &testMessage{Value: "big"}, newTestMessage); err != nil {
				t.Fatalf("first call: %v", err)
			}
			first := recorder.last()
			if _, err := Unary(ctx, client, connectionStatsMethod, &testMessage{}, newTestMessage); err != nil {
				t.Fatalf("second call: %v", err)
			}
			second := recorder.last()

			for _, stats := range []ConnectionStats{first, second} {
				if stats.Transport() != transport.kind {
					t.Fatalf("Transport() = %q, want %q", stats.Transport(), transport.kind)
				}
				checkConnectionStatsFields(t, stats, transport.kind)
			}
			// The second call runs on the connection that carried the first
			// call's response.
			if before, ok := first.BytesSent(); ok {
				after, _ := second.BytesSent()
				if after < before+connectionStatsResponseSize {
					t.Errorf("BytesSent() went from %d to %d across a %d-byte response, want it to grow by at least that", before, after, connectionStatsResponseSize)
				}
			}
			if before, ok := first.PacketsSent(); ok {
				if after, _ := second.PacketsSent(); after <= before {
					t.Errorf("PacketsSent() went from %d to %d across a response, want it to grow", before, after)
				}
			}
		})
	}
}

func TestChannelsReadTheConnectionStats(t *testing.T) {
	pki := newTestPKI(t)
	server := NewServer()
	RegisterUnary(server, connectionStatsMethod, newTestMessage, func(context.Context, *testMessage) (*testMessage, error) {
		return &testMessage{}, nil
	})
	listener := serveTestListener(t, server, ListenOptions{TLSConfig: pki.server})

	for _, transport := range testTransports {
		if !transport.native {
			continue
		}
		t.Run(transport.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
			defer cancel()
			client := transport.dial(t, pki, listener)
			channel, ok := client.(*Channel)
			if !ok {
				t.Fatalf("a native transport dialed %T, want a *Channel", client)
			}
			first := channel.ConnectionStats()
			// The server answers once it has the whole request, so the
			// channel has sent it by the time the call returns.
			request := &testMessage{Value: strings.Repeat("x", connectionStatsResponseSize)}
			if _, err := Unary(ctx, channel, connectionStatsMethod, request, newTestMessage); err != nil {
				t.Fatalf("call: %v", err)
			}
			second := channel.ConnectionStats()

			for _, stats := range []ConnectionStats{first, second} {
				if stats.Transport() != transport.kind {
					t.Fatalf("Transport() = %q, want %q", stats.Transport(), transport.kind)
				}
				checkConnectionStatsFields(t, stats, transport.kind)
			}
			if before, ok := first.BytesSent(); ok {
				after, _ := second.BytesSent()
				if after < before+connectionStatsResponseSize {
					t.Errorf("BytesSent() went from %d to %d across a %d-byte request, want it to grow by at least that", before, after, connectionStatsResponseSize)
				}
			}
			if before, ok := first.PacketsSent(); ok {
				if after, _ := second.PacketsSent(); after <= before {
					t.Errorf("PacketsSent() went from %d to %d across a request, want it to grow", before, after)
				}
			}

			if err := channel.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if stats := channel.ConnectionStats(); stats != (ConnectionStats{}) {
				t.Fatalf("ConnectionStats() of a closed channel = %+v, want an empty snapshot", stats)
			}
		})
	}
}

// checkConnectionStatsFields checks that stats, read from a call over kind on
// a loopback connection, has the fields the transport reports and no others.
func checkConnectionStatsFields(t *testing.T, stats ConnectionStats, kind TransportKind) {
	t.Helper()
	tcpWithoutStats := kind.TCPFallback() && runtime.GOOS != "linux"
	durations := []struct {
		name  string
		read  func() (time.Duration, bool)
		known bool
	}{
		{"SmoothedRTT", stats.SmoothedRTT, !tcpWithoutStats},
		{"MinRTT", stats.MinRTT, !tcpWithoutStats},
		// TCP_INFO has no latest RTT sample.
		{"LatestRTT", stats.LatestRTT, !kind.TCPFallback()},
		{"RTTVariation", stats.RTTVariation, !tcpWithoutStats},
	}
	for _, field := range durations {
		value, ok := field.read()
		if ok != field.known {
			t.Errorf("%s() known = %v, want %v", field.name, ok, field.known)
		}
		if ok && value < 0 {
			t.Errorf("%s() = %v, want a duration that is not negative", field.name, value)
		}
		if !ok && value != 0 {
			t.Errorf("%s() = %v while unknown, want 0", field.name, value)
		}
	}
	counts := []struct {
		name     string
		read     func() (uint64, bool)
		positive bool
	}{
		{"CongestionWindow", stats.CongestionWindow, true},
		{"BytesSent", stats.BytesSent, true},
		{"PacketsSent", stats.PacketsSent, true},
		// Loopback loses nothing, but the count is known.
		{"BytesLost", stats.BytesLost, false},
		{"PacketsLost", stats.PacketsLost, false},
	}
	for _, field := range counts {
		value, ok := field.read()
		if ok == tcpWithoutStats {
			t.Errorf("%s() known = %v, want %v", field.name, ok, !tcpWithoutStats)
		}
		if ok && field.positive && value == 0 {
			t.Errorf("%s() = 0, want a positive count", field.name)
		}
	}
}

// loopbackTCPPair returns the two ends of a loopback TCP connection, the
// server's first, after the server sent the client 5 bytes.
func loopbackTCPPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	listener, err := new(net.ListenConfig).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			close(accepted)
			return
		}
		accepted <- conn
	}()
	client, err := new(net.Dialer).DialContext(ctx, "tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	server, ok := <-accepted
	if !ok {
		t.Fatal("accept failed")
	}
	// Tests may close it themselves.
	t.Cleanup(func() { _ = server.Close() })
	if _, err := server.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(client, make([]byte, 5)); err != nil {
		t.Fatal(err)
	}
	return server, client
}

func TestTCPConnectionStatsEndWithTheSocket(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("only Linux reports the stats of a TCP connection")
	}
	conn, _ := loopbackTCPPair(t)
	source := tcpStatsSource(conn)
	if source == nil {
		t.Fatal("tcpStatsSource found no socket under a TCP connection")
	}
	stats := ConnectionStats{transport: TransportQMux}
	source.readConnectionStats(&stats)
	if sent, ok := stats.BytesSent(); !ok || sent < 5 {
		t.Fatalf("BytesSent() = %d, %v, want at least the 5 bytes written", sent, ok)
	}

	_ = conn.Close()
	stats = ConnectionStats{transport: TransportQMux}
	source.readConnectionStats(&stats)
	if stats.known != 0 {
		t.Fatalf("the stats of a closed socket know fields %b, want none", stats.known)
	}
	if stats.Transport() != TransportQMux {
		t.Fatalf("Transport() = %q, want %q", stats.Transport(), TransportQMux)
	}
}

func TestTCPStatsSourceUnwrapsConnections(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("only Linux reports the stats of a TCP connection")
	}
	conn, _ := loopbackTCPPair(t)
	// The HTTP server sees the TLS connection over the PROXY header's.
	wrapped := tls.Server(&proxiedConn{Conn: conn}, &tls.Config{})
	source := tcpStatsSource(wrapped)
	if source == nil {
		t.Fatal("tcpStatsSource found no socket under TLS and a PROXY header")
	}
	stats := ConnectionStats{}
	source.readConnectionStats(&stats)
	if _, ok := stats.SmoothedRTT(); !ok {
		t.Fatal("the stats of the wrapped socket have no RTT")
	}

	pipe, other := net.Pipe()
	defer func() { _ = pipe.Close() }()
	defer func() { _ = other.Close() }()
	if source := tcpStatsSource(tls.Server(&proxiedConn{Conn: pipe}, &tls.Config{})); source != nil {
		t.Fatalf("tcpStatsSource(pipe) = %v, want nil: a pipe is no socket", source)
	}
}

func TestConnectionStatsOfATestHandlerContext(t *testing.T) {
	info, _ := HandlerContextFromContext(NewHandlerContext(context.Background(), HandlerContext{FullMethod: connectionStatsMethod, Transport: TransportHTTP2}))
	stats := info.ConnectionStats()
	if stats.Transport() != TransportHTTP2 || stats.known != 0 {
		t.Fatalf("ConnectionStats() = %+v, want only the transport", stats)
	}
}
