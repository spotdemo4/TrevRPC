package trevrpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/quic-go/qlogwriter"
	"github.com/quic-go/webtransport-go"

	"trev.zip/llc/trevrpc/trevrpc-go/qmux"
)

// The library ships native QUIC and QMux clients only. These test-only
// clients speak HTTP/3, HTTP/2, WebTransport and QMux over WebSocket so the
// server's handling of each stays covered. They reuse the production
// streamClient by adapting their streams to clientStream.

// newHTTP3TestClient returns a Transport that sends every RPC as one
// POST /trevrpc request over HTTP/3.
func newHTTP3TestClient(t testing.TB, pki testPKI, listener *Listener) Transport {
	t.Helper()
	return newHTTP3TestClientAt(t, pki, listener.Addr().String())
}

// newHTTP3TestClientAt returns a Transport that sends every RPC as one
// HTTP/3 request to addr.
func newHTTP3TestClientAt(t testing.TB, pki testPKI, addr string) Transport {
	t.Helper()
	roundTripper := &http3.Transport{TLSClientConfig: pki.client.Clone()}
	t.Cleanup(func() { _ = roundTripper.Close() })
	opener := httpTestOpener{
		roundTripper: roundTripper,
		url:          "https://" + addr + DefaultHTTPPath,
	}
	return newHTTPTestStreamClient(opener)
}

// newHTTP2TestClient returns a Transport that sends every RPC as one
// POST /trevrpc request over HTTP/2 on the TCP listener.
func newHTTP2TestClient(t testing.TB, pki testPKI, listener *Listener) Transport {
	t.Helper()
	return newHTTP2TestClientAt(t, pki, listener.TCPAddr().String(), nil)
}

// newHTTP2TestClientAt returns a Transport that sends every RPC as one
// HTTP/2 request to addr, with configure applied to the HTTP transport, when
// not nil.
func newHTTP2TestClientAt(t testing.TB, pki testPKI, addr string, configure func(*http.Transport)) Transport {
	t.Helper()
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	conns := &dialedConns{}
	roundTripper := &http.Transport{TLSClientConfig: pki.client.Clone(), Protocols: protocols, DialContext: conns.dial}
	if configure != nil {
		configure(roundTripper)
	}
	// A connection whose last call left a stream open is not idle, and
	// CloseIdleConnections would leave it to the server's shutdown, which
	// waits a second for the client after its GOAWAY (#502). The test is
	// over, so its connections close outright, as a client that exits does.
	t.Cleanup(func() {
		roundTripper.CloseIdleConnections()
		conns.closeAll()
	})
	opener := httpTestOpener{
		roundTripper: roundTripper,
		url:          "https://" + addr + DefaultHTTPPath,
	}
	return newHTTPTestStreamClient(opener)
}

// dialedConns dials TCP connections and keeps them, so that a test client's
// cleanup can close them whatever state they are in.
type dialedConns struct {
	mu    sync.Mutex
	conns []net.Conn
}

func (d *dialedConns) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	conn, err := new(net.Dialer).DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.conns = append(d.conns, conn)
	return conn, nil
}

func (d *dialedConns) closeAll() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, conn := range d.conns {
		_ = conn.Close()
	}
	d.conns = nil
}

// newQMuxTestClient returns a Channel over QMux over TLS on the TCP listener.
func newQMuxTestClient(t testing.TB, pki testPKI, listener *Listener) *Channel {
	t.Helper()
	channel, err := newQMuxTestClientAt(t, pki, listener.TCPAddr().String())
	if err != nil {
		t.Fatalf("QMux dial: %v", err)
	}
	return channel
}

// newQMuxTestClientAt dials addr with TransportTCPOnly, as a client that
// falls back to QMux over TLS does, and returns the Channel or the error of
// the dial.
func newQMuxTestClientAt(t testing.TB, pki testPKI, addr string) (*Channel, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	channel, err := Dial(ctx, addr, DialOptions{TLSConfig: pki.client, Transport: TransportTCPOnly})
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { _ = channel.Close() })
	if transport := channel.Transport(); transport != TransportQMux {
		t.Fatalf("Transport = %q, want qmux", transport)
	}
	return channel, nil
}

// newWebSocketTestClient returns a Transport that runs RPCs on the streams of
// one QMux over WebSocket session to /trevrpc, as the browser fallback does.
func newWebSocketTestClient(t testing.TB, pki testPKI, listener *Listener, origin string) Transport {
	t.Helper()
	session, err := dialWebSocketTestSession(t, pki, listener, origin)
	if err != nil {
		t.Fatalf("WebSocket dial: %v", err)
	}
	t.Cleanup(func() { _ = session.CloseWithError(0, "test done") })
	return newStreamClient(qmuxOpener{session}, DefaultMaxFrameSize)
}

func dialWebSocketTestSession(t testing.TB, pki testPKI, listener *Listener, origin string) (*qmux.Session, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	header := http.Header{}
	if origin != "" {
		header.Set("Origin", origin)
	}
	httpClient := &http.Client{Transport: &http.Transport{TLSClientConfig: pki.client.Clone()}}
	conn, response, err := websocket.Dial(ctx, "wss://"+listener.TCPAddr().String()+DefaultHTTPPath, &websocket.DialOptions{
		HTTPClient:   httpClient,
		HTTPHeader:   header,
		Subprotocols: []string{QMuxALPN},
	})
	if response != nil && response.Body != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		if response != nil {
			return nil, fmt.Errorf("%w (HTTP %d)", err, response.StatusCode)
		}
		return nil, err
	}
	conn.SetReadLimit(qmuxMaxRecordSize)
	return qmux.Open(ctx, qmux.NewMessageConn(newWebSocketMessages(conn), qmuxMaxRecordSize), qmux.RoleClient, clientQMuxConfig(DefaultMaxFrameSize))
}

// newHTTPTestStreamClient returns a client of the ordinary HTTP mapping, which
// sends no priority updates.
func newHTTPTestStreamClient(opener httpTestOpener) *streamClient {
	client := newStreamClient(opener, DefaultMaxFrameSize)
	client.priorityUpdates = false
	return client
}

type httpTestOpener struct {
	roundTripper http.RoundTripper
	url          string
}

func (o httpTestOpener) openStream(ctx context.Context) (clientStream, error) {
	body, writer := io.Pipe()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, o.url, body)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", httpContentType)
	stream := &http3TestStream{writer: writer, ready: make(chan struct{})}
	go func() {
		defer close(stream.ready)
		response, err := o.roundTripper.RoundTrip(request)
		if err == nil && response.StatusCode != http.StatusOK {
			status := response.Status
			_ = response.Body.Close()
			response, err = nil, fmt.Errorf("unexpected HTTP status %s", status)
		}
		stream.response, stream.err = response, err
	}()
	return stream, nil
}

// http3TestStream writes the request body and reads the response body of one request.
type http3TestStream struct {
	writer   *io.PipeWriter
	ready    chan struct{}
	response *http.Response
	err      error
}

func (s *http3TestStream) Read(p []byte) (int, error) {
	<-s.ready
	if s.err != nil {
		return 0, s.err
	}
	return s.response.Body.Read(p)
}

// Write writes request body bytes. A server that rejects the request with an
// HTTP status can do so before the body is written, which closes the body;
// the write then reports that status rather than the closed pipe.
func (s *http3TestStream) Write(p []byte) (int, error) {
	n, err := s.writer.Write(p)
	if err != nil {
		<-s.ready
		if s.err != nil {
			return n, s.err
		}
	}
	return n, err
}
func (s *http3TestStream) Close() error { return s.writer.Close() }

func (s *http3TestStream) SetReadDeadline(time.Time) error { return nil }

func (s *http3TestStream) cancelRead() {
	select {
	case <-s.ready:
		if s.response != nil {
			_ = s.response.Body.Close()
		}
	default:
	}
}

// cancelWrite aborts the request body. HTTP/2 cannot abort one direction of a
// stream: failing the body resets the whole stream and discards the response.
// Once the response is flowing the server has settled the call, so the body is
// only ended, which leaves the response readable.
func (s *http3TestStream) cancelWrite() {
	select {
	case <-s.ready:
		if s.response != nil {
			_ = s.writer.Close()
			return
		}
	default:
	}
	_ = s.writer.CloseWithError(errors.New("request cancelled"))
}

// newWebTransportTestClient returns a Transport that runs RPCs on the streams
// of one WebTransport session to /trevrpc.
func newWebTransportTestClient(t testing.TB, pki testPKI, listener *Listener, origin string, config *webtransport.Config) Transport {
	t.Helper()
	return newStreamClient(newWebTransportTestOpener(t, pki, listener, origin, config), DefaultMaxFrameSize)
}

// newWebTransportTestOpener opens one WebTransport session and returns an
// opener for raw streams on it. A config with limits makes the client advertise
// WT_INITIAL_* SETTINGS, as Safari does, which enables session flow control.
func newWebTransportTestOpener(t testing.TB, pki testPKI, listener *Listener, origin string, config *webtransport.Config) streamOpener {
	t.Helper()
	return dialWebTransportTestOpener(t, pki, listener, webTransportTestDial{origin: origin, config: config})
}

// dialWebTransportTestOpener opens the WebTransport session dial describes and
// returns an opener for raw streams on it.
func dialWebTransportTestOpener(t testing.TB, pki testPKI, listener *Listener, dial webTransportTestDial) streamOpener {
	t.Helper()
	response, session, err := dialWebTransportTest(pki, listener, dial)
	if err != nil {
		t.Fatalf("WebTransport dial: %v", err)
	}
	var closeOnce sync.Once
	t.Cleanup(func() {
		closeOnce.Do(func() { _ = session.CloseWithError(0, "test done") })
		// The body is the CONNECT stream the session owns; release it after the session.
		_ = response.Body.Close()
	})
	return webTransportTestOpener{session}
}

// webTransportTestDial describes one WebTransport CONNECT request.
type webTransportTestDial struct {
	origin string
	config *webtransport.Config
	// protocols are the application protocols the client offers in
	// WT-Available-Protocols; none sends no header.
	protocols []string
	// available, if set, is sent as WT-Available-Protocols verbatim and takes
	// precedence over protocols, which lets tests send malformed fields.
	available string
	// addr, if set, is dialed instead of the listener's UDP address.
	addr string
	// quicTracer, if set, traces the client's QUIC connection.
	quicTracer func(context.Context, bool, quic.ConnectionID) qlogwriter.Trace
}

// dialWebTransportTest opens one WebTransport session to /trevrpc. Like
// webtransport.Transport.Dial it returns the CONNECT response even when the
// server refuses the session, together with the error.
func dialWebTransportTest(pki testPKI, listener *Listener, dial webTransportTestDial) (*http.Response, *webtransport.Session, error) {
	wt := &webtransport.Transport{
		Config:               dial.config,
		TLSClientConfig:      pki.client.Clone(),
		QUICConfig:           &quic.Config{EnableDatagrams: true, EnableStreamResetPartialDelivery: true, Tracer: dial.quicTracer},
		ApplicationProtocols: dial.protocols,
	}
	header := http.Header{}
	if dial.origin != "" {
		header.Set("Origin", dial.origin)
	}
	if dial.available != "" {
		header.Set(wtAvailableProtocolsHeader, dial.available)
	}
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	addr := dial.addr
	if addr == "" {
		addr = listener.Addr().String()
	}
	return wt.Dial(ctx, "https://"+addr+DefaultHTTPPath, header)
}

type webTransportTestOpener struct{ session *webtransport.Session }

func (o webTransportTestOpener) openStream(ctx context.Context) (clientStream, error) {
	stream, err := o.session.OpenStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	return webTransportTestStream{stream}, nil
}

type webTransportTestStream struct{ *webtransport.Stream }

func (s webTransportTestStream) cancelRead()  { s.CancelRead(streamErrorCancelled) }
func (s webTransportTestStream) cancelWrite() { s.CancelWrite(streamErrorCancelled) }
