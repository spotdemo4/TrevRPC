package trevrpc

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go/quicvarint"
)

const (
	earlySafeMethod   = "/test.Early/Safe"
	earlyUnsafeMethod = "/test.Early/Unsafe"
)

// earlyServer is a listener with a route that takes early data and one that does not,
// which count the calls they run, and those of them that ran from early data
// (HandlerContext.EarlyData).
type earlyServer struct {
	listener               *Listener
	safe, unsafe           atomic.Int32
	safeEarly, unsafeEarly atomic.Int32
}

// countCall counts a call that runs with ctx in calls, and in early when it
// runs from early data.
func countCall(ctx context.Context, calls, early *atomic.Int32) {
	calls.Add(1)
	if info, ok := HandlerContextFromContext(ctx); ok && info.EarlyData {
		early.Add(1)
	}
}

// startEarlyServer starts a listener whose session tickets are encrypted with
// key, so that servers started with the same key resume each other's
// sessions, as servers behind a load balancer do.
func startEarlyServer(t *testing.T, pki testPKI, key [32]byte, earlyData bool) *earlyServer {
	t.Helper()
	s := &earlyServer{}
	server := NewServer()
	RegisterUnary(server, earlySafeMethod, newTestMessage, func(ctx context.Context, request *testMessage) (*testMessage, error) {
		countCall(ctx, &s.safe, &s.safeEarly)
		return &testMessage{Value: request.Value}, nil
	}, RouteEarlyData())
	RegisterUnary(server, earlyUnsafeMethod, newTestMessage, func(ctx context.Context, request *testMessage) (*testMessage, error) {
		countCall(ctx, &s.unsafe, &s.unsafeEarly)
		return &testMessage{Value: request.Value}, nil
	})
	tlsConfig := pki.server.Clone()
	tlsConfig.SetSessionTicketKeys([][32]byte{key})
	s.listener = serveTestListener(t, server, ListenOptions{TLSConfig: tlsConfig, DisableTCP: true, EarlyData: earlyData})
	return s
}

// newTicketKey returns a random session ticket key.
func newTicketKey(t *testing.T) [32]byte {
	t.Helper()
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		t.Fatal(err)
	}
	return key
}

// earlyClientTLS returns the client TLS configuration of pki with a session
// cache of its own, which channels dialed with it share.
func earlyClientTLS(pki testPKI) *tls.Config {
	config := pki.client.Clone()
	config.ClientSessionCache = tls.NewLRUClientSessionCache(4)
	return config
}

// dialEarly dials addr over QUIC with early data.
func dialEarly(t *testing.T, addr string, tlsConfig *tls.Config) *Channel {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	channel, err := testDial(ctx, addr, DialOptions{TLSConfig: tlsConfig, Transport: TransportQUICOnly, EarlyData: true})
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = channel.Close() })
	return channel
}

// primeSession connects to server once, so that tlsConfig's session cache
// holds a ticket that allows early data.
func primeSession(t *testing.T, server *earlyServer, tlsConfig *tls.Config) {
	t.Helper()
	channel := dialEarly(t, server.listener.Addr().String(), tlsConfig)
	if early := channelEarly(t, channel); early != nil {
		t.Fatal("the first connection holds 0-RTT keys without a session")
	}
	callEarly(t, channel, earlySafeMethod)
	// The ticket arrives after the handshake.
	eventually(t, "a session ticket", func() bool {
		session, ok := tlsConfig.ClientSessionCache.Get(tlsConfig.ServerName)
		return ok && session != nil
	})
	_ = channel.Close()
}

// channelEarly returns the early handshake of the channel's connection, nil
// when the connection completed its handshake before it became ready.
func channelEarly(t *testing.T, channel *Channel) *earlyHandshake {
	t.Helper()
	generation, err := channel.currentGeneration()
	if err != nil {
		t.Fatal(err)
	}
	return generation.(*streamGeneration).early
}

func callEarly(t *testing.T, channel *Channel, method string, options ...CallOption) {
	t.Helper()
	if err := tryCallEarly(channel, method, options...); err != nil {
		t.Fatal(err)
	}
}

// tryCallEarly calls method on channel and checks that it echoes its request.
func tryCallEarly(channel *Channel, method string, options ...CallOption) error {
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	response, err := Unary(ctx, channel, method, &testMessage{Value: method}, newTestMessage, options...)
	if err != nil {
		return fmt.Errorf("%s: %w", method, err)
	}
	if response.Value != method {
		return fmt.Errorf("%s returned %q", method, response.Value)
	}
	return nil
}

// goCallEarly calls method on channel in a goroutine of its own, and returns
// the channel its result arrives on.
func goCallEarly(channel *Channel, method string, options ...CallOption) chan error {
	done := make(chan error, 1)
	go func() { done <- tryCallEarly(channel, method, options...) }()
	return done
}

// awaitCall waits for the result of a call goCallEarly started.
func awaitCall(t *testing.T, name string, done chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	case <-time.After(rpcTestTimeout):
		t.Fatalf("%s did not finish", name)
	}
}

// pending reports whether a call goCallEarly started has yet to finish.
func pending(done chan error) bool {
	select {
	case err := <-done:
		// Put the result back for awaitCall; the buffer has room for it.
		done <- err
		return false
	default:
		return true
	}
}

// countHeldCalls counts the calls the server starts holding until the
// handshake of their connection completes, for the length of the test.
func countHeldCalls(t *testing.T) *atomic.Int32 {
	t.Helper()
	var held atomic.Int32
	testHookHandshakeHeld = func() { held.Add(1) }
	t.Cleanup(func() { testHookHandshakeHeld = nil })
	return &held
}

func TestEarlyDataRunsOnlyOptedInCallsBeforeTheHandshake(t *testing.T) {
	held := countHeldCalls(t)
	pki := newTestPKI(t)
	server := startEarlyServer(t, pki, newTicketKey(t), true)
	tlsConfig := earlyClientTLS(pki)
	primeSession(t, server, tlsConfig)

	// The relay holds back the packets that complete the client's handshake
	// until the test releases them.
	relay := startQUICRelay(t, server.listener.Addr())
	channel := dialEarly(t, relay.addr(), tlsConfig)
	if channelEarly(t, channel) == nil {
		t.Fatal("the resumed connection holds no 0-RTT keys")
	}

	safe := goCallEarly(channel, earlySafeMethod, WithEarlyData())
	// A client that marks a call for early data when its method does not
	// take it sends it early, but the server holds it until the handshake
	// completes.
	lying := goCallEarly(channel, earlyUnsafeMethod, WithEarlyData())
	// A call of a method that does not take early data waits for the
	// handshake on the client.
	honest := goCallEarly(channel, earlyUnsafeMethod)

	// The early-data call is served while the handshake is held back.
	awaitCall(t, "the early-data call", safe)
	eventually(t, "the server holding the call sent early", func() bool { return held.Load() == 1 })
	if !pending(lying) || !pending(honest) || server.unsafe.Load() != 0 {
		t.Fatal("the other method ran before the handshake completed")
	}
	relay.release()
	awaitCall(t, "the call sent early", lying)
	awaitCall(t, "the call sent after the handshake", honest)

	if early := channelEarly(t, channel); early.rejected {
		t.Error("the server rejected 0-RTT")
	}
	if got := server.safe.Load(); got != 2 {
		t.Errorf("the early-data call ran %d times, want 2 (once priming)", got)
	}
	if got := server.unsafe.Load(); got != 2 {
		t.Errorf("the other method ran %d times, want 2", got)
	}
	// Only the call served while the handshake was held back ran from early
	// data: neither the priming call nor the held ones.
	if got := server.safeEarly.Load(); got != 1 {
		t.Errorf("the early-data method ran %d times from early data, want 1", got)
	}
	if got := server.unsafeEarly.Load(); got != 0 {
		t.Errorf("the other method ran %d times from early data, want 0", got)
	}
}

func TestEarlyDataReplayRunsNoOtherCall(t *testing.T) {
	held := countHeldCalls(t)
	pki := newTestPKI(t)
	key := newTicketKey(t)
	server := startEarlyServer(t, pki, key, true)
	// Another instance of the server, which shares its ticket key, as servers
	// behind a load balancer do: the attacker replays the flight to it.
	replica := startEarlyServer(t, pki, key, true)
	tlsConfig := earlyClientTLS(pki)
	primeSession(t, server, tlsConfig)

	relay := startQUICRelay(t, server.listener.Addr())
	channel := dialEarly(t, relay.addr(), tlsConfig)
	safe := goCallEarly(channel, earlySafeMethod, WithEarlyData())
	lying := goCallEarly(channel, earlyUnsafeMethod, WithEarlyData())
	awaitCall(t, "the early-data call", safe)
	eventually(t, "the server holding the call sent early", func() bool { return held.Load() == 1 })
	relay.release()
	awaitCall(t, "the call sent early", lying)
	if got := server.unsafe.Load(); got != 1 {
		t.Fatalf("the other method ran %d times, want 1", got)
	}

	relay.replay(t, replica.listener.Addr())
	eventually(t, "the replayed early-data call", func() bool { return replica.safe.Load() == 1 })
	// The replica holds the replayed call of the other method until a
	// handshake that never completes, since the attacker does not hold the
	// keys.
	eventually(t, "the replica holding the replayed call", func() bool { return held.Load() == 2 })
	if got := replica.unsafe.Load(); got != 0 {
		t.Errorf("the replayed call of the other method ran %d times", got)
	}
	if got := replica.safeEarly.Load(); got != 1 {
		t.Errorf("the replayed early-data call ran from early data %d times, want 1", got)
	}
}

func TestEarlyDataSkipsCallsThatCannotBeSentAgainAsTheyWere(t *testing.T) {
	for _, test := range []struct {
		name    string
		kind    RPCKind
		options []CallOption
		want    bool
	}{
		{"unary", RPCKindUnary, []CallOption{WithEarlyData()}, true},
		{"server-streaming", RPCKindServerStreaming, []CallOption{WithEarlyData()}, true},
		{"not opted in", RPCKindUnary, nil, false},
		{"client-streaming", RPCKindClientStreaming, []CallOption{WithEarlyData()}, false},
		{"bidirectional", RPCKindBidirectionalStreaming, []CallOption{WithEarlyData()}, false},
		{"droppable responses", RPCKindServerStreaming, []CallOption{WithEarlyData(), WithDelivery(MethodDelivery{Responses: DeliveryDroppable})}, false},
		// A resent call would lose the priority changes made meanwhile.
		{"priority updates", RPCKindServerStreaming, []CallOption{WithEarlyData(), WithPriorityUpdates()}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := defaultCallConfig()
			for _, option := range test.options {
				option(&config)
			}
			request, err := prepareClientRequest("/test.Early/Call", test.kind, config, clientDeadline{}, time.Now)
			if err != nil {
				t.Fatal(err)
			}
			if got := sendsEarly(request); got != test.want {
				t.Errorf("sendsEarly = %t, want %t", got, test.want)
			}
		})
	}
}

func TestRouteEarlyDataPanicsOnRoutesWhoseRequestsStream(t *testing.T) {
	for name, register := range map[string]func(*Server){
		"client-streaming": func(server *Server) {
			RegisterClientStreaming(server, "/test.Early/Upload", newTestMessage, func(context.Context, MessageStream[*testMessage]) (*testMessage, error) {
				return nil, nil
			}, RouteEarlyData())
		},
		"bidirectional": func(server *Server) {
			RegisterBidirectionalStreaming(server, "/test.Early/Chat", newTestMessage, func(context.Context, MessageStream[*testMessage]) (MessageStream[*testMessage], error) {
				return nil, nil
			}, RouteEarlyData())
		},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("registering did not panic")
				}
			}()
			register(NewServer())
		})
	}
}

func TestEarlyDataRejectedSendsCallsAgain(t *testing.T) {
	pki := newTestPKI(t)
	key := newTicketKey(t)
	server := startEarlyServer(t, pki, key, true)
	// The other instance resumes the session but takes no early data.
	refusing := startEarlyServer(t, pki, key, false)
	tlsConfig := earlyClientTLS(pki)
	primeSession(t, server, tlsConfig)

	channel := dialEarly(t, refusing.listener.Addr().String(), tlsConfig)
	early := channelEarly(t, channel)
	if early == nil {
		t.Fatal("the resumed connection holds no 0-RTT keys")
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() { callEarly(t, channel, earlySafeMethod, WithEarlyData()) })
	}
	wg.Go(func() { callEarly(t, channel, earlyUnsafeMethod) })
	wg.Wait()
	if !early.rejected {
		t.Fatal("the server accepted 0-RTT")
	}
	if got := refusing.safe.Load(); got != 4 {
		t.Errorf("the calls sent early ran %d times, want 4", got)
	}
	if got := refusing.unsafe.Load(); got != 1 {
		t.Errorf("the call of the other method ran %d times, want 1", got)
	}
	if got := refusing.safeEarly.Load() + refusing.unsafeEarly.Load(); got != 0 {
		t.Errorf("%d calls ran from early data the server rejected", got)
	}
	// The connection serves calls normally afterwards.
	callEarly(t, channel, earlySafeMethod, WithEarlyData())
	callEarly(t, channel, earlyUnsafeMethod)
}

// quicRelay forwards the datagrams of one QUIC client to a server. It holds
// back the client's datagrams that carry Handshake or 1-RTT packets, which
// complete its handshake, until release, and records the others, its Initial
// and 0-RTT packets, which an attacker can replay.
type quicRelay struct {
	conn     *net.UDPConn
	upstream *net.UDPConn

	mu       sync.Mutex
	client   *net.UDPAddr
	early    [][]byte
	held     [][]byte
	released bool
}

func startQUICRelay(t *testing.T, server net.Addr) *quicRelay {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	upstream, err := net.DialUDP("udp", nil, server.(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	r := &quicRelay{conn: conn, upstream: upstream}
	t.Cleanup(func() {
		_ = conn.Close()
		_ = upstream.Close()
	})
	go r.forwardFromClient()
	go r.forwardToClient()
	return r
}

func (r *quicRelay) addr() string { return r.conn.LocalAddr().String() }

// release forwards the datagrams held back so far, and every later one at
// once.
func (r *quicRelay) release() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.released = true
	for _, datagram := range r.held {
		_, _ = r.upstream.Write(datagram)
	}
	r.held = nil
}

func (r *quicRelay) forwardFromClient() {
	buffer := make([]byte, 65536)
	for {
		n, client, err := r.conn.ReadFromUDP(buffer)
		if err != nil {
			return
		}
		datagram := bytes.Clone(buffer[:n])
		r.mu.Lock()
		r.client = client
		advances := advancesHandshake(datagram)
		if !advances {
			r.early = append(r.early, datagram)
		} else if !r.released {
			r.held = append(r.held, datagram)
			r.mu.Unlock()
			continue
		}
		r.mu.Unlock()
		_, _ = r.upstream.Write(datagram)
	}
}

func (r *quicRelay) forwardToClient() {
	buffer := make([]byte, 65536)
	for {
		n, err := r.upstream.Read(buffer)
		if err != nil {
			return
		}
		r.mu.Lock()
		client := r.client
		r.mu.Unlock()
		if client != nil {
			_, _ = r.conn.WriteToUDP(buffer[:n], client)
		}
	}
}

// replay sends the client's recorded Initial and 0-RTT datagrams to server
// from a socket of its own, which ignores what the server answers.
func (r *quicRelay) replay(t *testing.T, server net.Addr) {
	t.Helper()
	conn, err := net.DialUDP("udp", nil, server.(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	go func() {
		buffer := make([]byte, 65536)
		for {
			if _, err := conn.Read(buffer); err != nil {
				return
			}
		}
	}()
	r.mu.Lock()
	early := r.early
	r.mu.Unlock()
	if len(early) == 0 {
		t.Fatal("the relay recorded no Initial or 0-RTT datagrams")
	}
	for _, datagram := range early {
		if _, err := conn.Write(datagram); err != nil {
			t.Fatal(err)
		}
	}
}

// advancesHandshake reports whether a client datagram carries a Handshake or
// 1-RTT packet: the client's Finished, or what it sends once it has sent it.
// It reads the long headers of QUIC version 1 to find coalesced packets.
func advancesHandshake(datagram []byte) bool {
	for len(datagram) > 0 && !allZero(datagram) {
		if datagram[0]&0x80 == 0 {
			return true // a short header: 1-RTT
		}
		packetType := (datagram[0] >> 4) & 0x3
		if packetType == 2 {
			return true // Handshake
		}
		i := 5
		if len(datagram) <= i {
			return false
		}
		i += 1 + int(datagram[i]) // destination connection ID
		if len(datagram) <= i {
			return false
		}
		i += 1 + int(datagram[i]) // source connection ID
		if len(datagram) <= i {
			return false
		}
		if packetType == 0 { // Initial: the token
			tokenLen, n, err := quicvarint.Parse(datagram[i:])
			if err != nil {
				return false
			}
			i += n + int(tokenLen)
		}
		length, n, err := quicvarint.Parse(datagram[i:])
		if err != nil {
			return false
		}
		i += n + int(length)
		if i > len(datagram) {
			return false
		}
		datagram = datagram[i:]
	}
	return false
}

func allZero(data []byte) bool {
	for _, b := range data {
		if b != 0 {
			return false
		}
	}
	return true
}
