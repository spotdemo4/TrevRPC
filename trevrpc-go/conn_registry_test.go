package trevrpc

import (
	"net"
	"slices"
	"testing"
)

// count is the number of registered connections.
func (r *connRegistry) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.conns)
}

// waitForConns waits until listener has registered want live connections.
// The listener registers a connection right after it stamps the accept time,
// so a registered connection's accept time is in the past.
func waitForConns(t *testing.T, listener *Listener, want int) {
	t.Helper()
	if !waitUntil(func() bool { return listener.conns.count() == want }) {
		t.Fatalf("listener connections = %d, want %d", listener.conns.count(), want)
	}
}

func TestConnRegistryTracksLiveConnections(t *testing.T) {
	var registry connRegistry
	if got := registry.count(); got != 0 {
		t.Fatalf("empty registry count = %d, want 0", got)
	}
	var closed []string
	removeFirst := registry.add(func(message string) { closed = append(closed, "first: "+message) })
	removeSecond := registry.add(func(message string) { closed = append(closed, "second: "+message) })
	if got := registry.count(); got != 2 {
		t.Fatalf("count after two adds = %d, want 2", got)
	}
	removeFirst()
	if got := registry.count(); got != 1 {
		t.Fatalf("count after one remove = %d, want 1", got)
	}
	registry.closeAll("bye")
	if want := []string{"second: bye"}; !slices.Equal(closed, want) {
		t.Fatalf("closeAll closed %q, want %q", closed, want)
	}
	removeSecond()
	if got := registry.count(); got != 0 {
		t.Fatalf("count after removing both = %d, want 0", got)
	}
}

func TestWaitForConnsSeesAcceptedConnection(t *testing.T) {
	listener := serveTestListener(t, NewServer(), ListenOptions{TLSConfig: newTestPKI(t).server})
	waitForConns(t, listener, 0)
	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", listener.TCPAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	waitForConns(t, listener, 1)
	_ = conn.Close()
	waitForConns(t, listener, 0)
}
