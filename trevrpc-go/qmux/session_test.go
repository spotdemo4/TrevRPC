package qmux

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"
)

func testParameters() Parameters {
	return Parameters{
		InitialMaxData:                 1 << 20,
		InitialMaxStreamDataBidiLocal:  256 << 10,
		InitialMaxStreamDataBidiRemote: 256 << 10,
		InitialMaxStreamDataUni:        256 << 10,
		InitialMaxStreamsBidi:          16,
		InitialMaxStreamsUni:           16,
		MaxRecordSize:                  64 << 10,
	}
}

// sessionPair opens a client and a server session over loopback TCP.
func sessionPair(t *testing.T, client, server Config) (*Session, *Session) {
	t.Helper()
	clientConn, serverConn := tcpPair(t)
	return openPair(t, clientConn, serverConn, client, server)
}

// tcpPair connects two loopback TCP connections.
func tcpPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := listener.Close(); err != nil {
			t.Errorf("close listener: %v", err)
		}
	}()
	var dialer net.Dialer
	clientConn, err := dialer.DialContext(t.Context(), "tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	serverConn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	return clientConn, serverConn
}

func openPair(t *testing.T, clientConn, serverConn net.Conn, client, server Config) (*Session, *Session) {
	t.Helper()
	return openRecordPair(t, NewStreamConn(clientConn, client.Parameters.maxRecordSize()),
		NewStreamConn(serverConn, server.Parameters.maxRecordSize()), client, server)
}

// openRecordPair opens a client and a server session over the given record
// connections, and closes both when the test ends.
func openRecordPair(t *testing.T, clientConn, serverConn RecordConn, client, server Config) (*Session, *Session) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var serverSession *Session
	var serverErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		serverSession, serverErr = Open(ctx, serverConn, RoleServer, server)
	}()
	clientSession, err := Open(ctx, clientConn, RoleClient, client)
	<-done
	if err != nil || serverErr != nil {
		t.Fatalf("open: client %v, server %v", err, serverErr)
	}
	t.Cleanup(func() {
		_ = clientSession.CloseWithError(0, "")
		_ = serverSession.CloseWithError(0, "")
		<-clientSession.Done()
		<-serverSession.Done()
	})
	return clientSession, serverSession
}

func defaultPair(t *testing.T) (*Session, *Session) {
	t.Helper()
	return sessionPair(t, Config{Parameters: testParameters()}, Config{Parameters: testParameters()})
}

// echo serves streams on session by copying each stream's data back.
func echo(session *Session) {
	for {
		stream, err := session.AcceptStream(context.Background())
		if err != nil {
			return
		}
		go func() {
			_, _ = io.Copy(stream, stream)
			_ = stream.Close()
		}()
	}
}

func roundTrip(t *testing.T, session *Session, payload []byte) {
	t.Helper()
	stream, err := session.OpenStreamSync(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	writeErr := make(chan error, 1)
	go func() {
		_, err := stream.Write(payload)
		if err == nil {
			err = stream.Close()
		}
		writeErr <- err
	}()
	got, err := io.ReadAll(stream)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if err := <-writeErr; err != nil {
		t.Fatalf("write: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("echo returned %d bytes, want %d", len(got), len(payload))
	}
}

func TestEcho(t *testing.T) {
	client, server := defaultPair(t)
	go echo(server)
	roundTrip(t, client, []byte("hello"))
	roundTrip(t, client, nil)
}

func TestFlowControlWindowsAreReplenished(t *testing.T) {
	params := Parameters{
		InitialMaxData:                 3000,
		InitialMaxStreamDataBidiLocal:  1000,
		InitialMaxStreamDataBidiRemote: 1000,
		InitialMaxStreamsBidi:          4,
	}
	client, server := sessionPair(t, Config{Parameters: params, StreamSendBuffer: 700}, Config{Parameters: params, StreamSendBuffer: 700})
	go echo(server)

	payload := bytes.Repeat([]byte("0123456789abcdef"), 64<<10)
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() { roundTrip(t, client, payload) })
	}
	wg.Wait()
}

func TestStreamLimitBlocksUntilAStreamCompletes(t *testing.T) {
	serverParams := testParameters()
	serverParams.InitialMaxStreamsBidi = 1
	client, server := sessionPair(t, Config{Parameters: testParameters()}, Config{Parameters: serverParams})
	go echo(server)

	first, err := client.OpenStreamSync(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := client.OpenStreamSync(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second stream opened beyond the limit: %v", err)
	}

	if _, err := first.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	_ = first.Close()
	if _, err := io.ReadAll(first); err != nil {
		t.Fatal(err)
	}
	roundTrip(t, client, []byte("after the first stream completed"))
}

func TestPeerResetFailsRead(t *testing.T) {
	client, server := defaultPair(t)
	stream, err := client.OpenStreamSync(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write([]byte("partial")); err != nil {
		t.Fatal(err)
	}
	accepted, err := server.AcceptStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	stream.CancelWrite(7)

	_, err = io.ReadAll(accepted)
	var streamErr *StreamError
	if !errors.As(err, &streamErr) || !streamErr.Remote || streamErr.ErrorCode != 7 {
		t.Fatalf("read after reset = %v, want remote stream error 7", err)
	}
}

// TestReadReturnsEOFWithTheLastData checks that a stream whose FIN has
// arrived hands its last bytes over together with io.EOF, as quic-go's streams
// do, so a reader learns of the end without another read.
func TestReadReturnsEOFWithTheLastData(t *testing.T) {
	client, server := defaultPair(t)
	stream, err := client.OpenStreamSync(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	accepted, err := server.AcceptStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	finKnown := func() bool {
		accepted.session.mu.Lock()
		defer accepted.session.mu.Unlock()
		return accepted.finalKnown
	}
	deadline := time.Now().Add(5 * time.Second)
	for !finKnown() {
		if time.Now().After(deadline) {
			t.Fatal("the FIN never arrived")
		}
		time.Sleep(time.Millisecond)
	}

	buf := make([]byte, 3)
	if n, err := accepted.Read(buf); n != 3 || err != nil {
		t.Fatalf("first read = %d, %v; want 3 bytes and no error", n, err)
	}
	if n, err := accepted.Read(buf); n != 2 || !errors.Is(err, io.EOF) || string(buf[:n]) != "lo" {
		t.Fatalf("last read = %q, %v; want \"lo\" with io.EOF", buf[:n], err)
	}
	if n, err := accepted.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("read after the end = %d, %v; want io.EOF", n, err)
	}
}

func TestStopSendingFailsWriteAndCancelsContext(t *testing.T) {
	client, server := defaultPair(t)
	stream, err := client.OpenStreamSync(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write([]byte("hi")); err != nil {
		t.Fatal(err)
	}
	accepted, err := server.AcceptStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	accepted.CancelRead(3)

	select {
	case <-stream.Context().Done():
	case <-time.After(5 * time.Second):
		t.Fatal("stream context was not cancelled by STOP_SENDING")
	}
	_, err = stream.Write([]byte("more"))
	var streamErr *StreamError
	if !errors.As(err, &streamErr) || !streamErr.Remote || streamErr.ErrorCode != 3 {
		t.Fatalf("write after STOP_SENDING = %v, want remote stream error 3", err)
	}
}

func TestCloseCancelsStreamContext(t *testing.T) {
	client, _ := defaultPair(t)
	stream, err := client.OpenStreamSync(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if stream.Context().Err() != nil {
		t.Fatal("new stream context is already cancelled")
	}
	_ = stream.Close()
	if stream.Context().Err() == nil {
		t.Fatal("Close did not cancel the stream context")
	}
}

func TestReadDeadline(t *testing.T) {
	client, _ := defaultPair(t)
	stream, err := client.OpenStreamSync(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
	if _, err := stream.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("read = %v, want deadline exceeded", err)
	}
}

func TestApplicationCloseReachesPeer(t *testing.T) {
	client, server := defaultPair(t)
	stream, err := client.OpenStreamSync(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write([]byte("last words")); err != nil {
		t.Fatal(err)
	}
	_ = stream.Close()
	_ = client.CloseWithError(42, "bye")

	accepted, err := server.AcceptStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(accepted)
	if err != nil || string(got) != "last words" {
		t.Fatalf("data written before close = %q, %v", got, err)
	}
	<-server.Context().Done()
	var appErr *ApplicationError
	if err := context.Cause(server.Context()); !errors.As(err, &appErr) || !appErr.Remote || appErr.ErrorCode != 42 || appErr.ErrorMessage != "bye" {
		t.Fatalf("server session ended with %v, want remote application error 42", err)
	}
	select {
	case <-client.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("closing session never released its connection")
	}
}

func TestIdleTimeout(t *testing.T) {
	params := testParameters()
	params.MaxIdleTimeout = 100 * time.Millisecond
	client, server := sessionPair(t, Config{Parameters: params}, Config{Parameters: testParameters()})
	for _, session := range []*Session{client, server} {
		select {
		case <-session.Context().Done():
		case <-time.After(5 * time.Second):
			t.Fatal("idle session was not closed")
		}
	}
	// Both sides share the negotiated timeout; whichever expires first ends
	// the connection for the other.
	clientErr, serverErr := context.Cause(client.Context()), context.Cause(server.Context())
	if !errors.Is(clientErr, ErrIdleTimeout) && !errors.Is(serverErr, ErrIdleTimeout) {
		t.Fatalf("sessions ended with %v and %v, want an idle timeout", clientErr, serverErr)
	}
}

func TestKeepAlivePreventsIdleTimeout(t *testing.T) {
	params := testParameters()
	params.MaxIdleTimeout = 150 * time.Millisecond
	client, _ := sessionPair(t, Config{Parameters: params}, Config{Parameters: testParameters(), KeepAlivePeriod: 40 * time.Millisecond})
	time.Sleep(500 * time.Millisecond)
	if err := client.Context().Err(); err != nil {
		t.Fatalf("session with keep-alives timed out: %v", context.Cause(client.Context()))
	}
}

type openResult struct {
	session *Session
	err     error
}

// rawPeer opens a client session whose server side the test drives byte by
// byte through the returned connection.
func rawPeer(t *testing.T, config Config) (net.Conn, <-chan openResult) {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	result := make(chan openResult, 1)
	go func() {
		session, err := Open(t.Context(), NewStreamConn(clientConn, DefaultMaxRecordSize), RoleClient, config)
		result <- openResult{session, err}
	}()
	t.Cleanup(func() { _ = serverConn.Close() })
	return serverConn, result
}

// openRaw completes the handshake of a rawPeer session.
func openRaw(t *testing.T, config Config) (*Session, net.Conn) {
	t.Helper()
	conn, result := rawPeer(t, config)
	go func() { _, _ = io.Copy(io.Discard, conn) }()
	if _, err := conn.Write(record(appendTransportParameters(nil, &Draft02, testParameters()))); err != nil {
		t.Fatal(err)
	}
	opened := <-result
	if opened.err != nil {
		t.Fatal(opened.err)
	}
	return opened.session, conn
}

func record(frames ...[]byte) []byte {
	var body []byte
	for _, frame := range frames {
		body = append(body, frame...)
	}
	return append(appendVarint(nil, uint64(len(body))), body...)
}

func TestFirstFrameMustBeTransportParameters(t *testing.T) {
	conn, result := rawPeer(t, Config{Parameters: testParameters()})
	go func() { _, _ = io.Copy(io.Discard, conn) }()
	if _, err := conn.Write(record(appendMaxData(nil, 10))); err != nil {
		t.Fatal(err)
	}
	err := (<-result).err
	var transportErr *TransportError
	if !errors.As(err, &transportErr) || transportErr.ErrorCode != ProtocolViolation {
		t.Fatalf("open = %v, want PROTOCOL_VIOLATION", err)
	}
}

func TestForbiddenFrameClosesWithFrameEncodingError(t *testing.T) {
	conn, result := rawPeer(t, Config{Parameters: testParameters(), CloseTimeout: 50 * time.Millisecond})
	received := make(chan []byte, 1)
	go func() { data, _ := io.ReadAll(conn); received <- data }()
	params := appendTransportParameters(nil, &Draft02, testParameters())
	if _, err := conn.Write(record(params)); err != nil {
		t.Fatal(err)
	}
	opened := <-result
	if opened.err != nil {
		t.Fatal(opened.err)
	}
	session := opened.session
	// ACK (0x02) is never valid in QMux.
	if _, err := conn.Write(record([]byte{0x02, 0, 0, 0, 0})); err != nil {
		t.Fatal(err)
	}
	<-session.Context().Done()
	var transportErr *TransportError
	if err := context.Cause(session.Context()); !errors.As(err, &transportErr) || transportErr.ErrorCode != FrameEncodingError {
		t.Fatalf("session ended with %v, want FRAME_ENCODING_ERROR", err)
	}
	data := <-received
	if !bytes.Contains(data, []byte{frameTypeConnectionClose, byte(FrameEncodingError)}) {
		t.Fatalf("peer did not receive CONNECTION_CLOSE: %x", data)
	}
}

func TestStreamDataGapIsProtocolViolation(t *testing.T) {
	session, conn := openRaw(t, Config{Parameters: testParameters()})
	// Server-initiated stream 1 starting at offset 5.
	if _, err := conn.Write(record(appendStreamFrame(nil, 1, 5, []byte("x"), false))); err != nil {
		t.Fatal(err)
	}
	<-session.Context().Done()
	var transportErr *TransportError
	if err := context.Cause(session.Context()); !errors.As(err, &transportErr) || transportErr.ErrorCode != ProtocolViolation {
		t.Fatalf("session ended with %v, want PROTOCOL_VIOLATION", err)
	}
}

// TestPingSequenceMayStartAtZero checks that the first QX_PING may carry
// sequence number 0. Draft-02 only requires sequence numbers to strictly
// increase, and the qmux crate that the Rust runtime uses starts at 0. A
// repeated sequence number is still a violation.
func TestPingSequenceMayStartAtZero(t *testing.T) {
	conn, result := rawPeer(t, Config{Parameters: testParameters(), CloseTimeout: 50 * time.Millisecond})
	var (
		mu       sync.Mutex
		received []byte
	)
	go func() {
		buf := make([]byte, 4096)
		for {
			n, err := conn.Read(buf)
			mu.Lock()
			received = append(received, buf[:n]...)
			mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	if _, err := conn.Write(record(appendTransportParameters(nil, &Draft02, testParameters()))); err != nil {
		t.Fatal(err)
	}
	opened := <-result
	if opened.err != nil {
		t.Fatal(opened.err)
	}
	session := opened.session

	if _, err := conn.Write(record(appendPing(nil, Draft02.PingType, 0))); err != nil {
		t.Fatal(err)
	}
	response := appendPing(nil, Draft02.PingResponseType, 0)
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		echoed := bytes.Contains(received, response)
		mu.Unlock()
		if echoed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no QX_PING response to sequence 0; session ended with %v", context.Cause(session.Context()))
		}
		time.Sleep(time.Millisecond)
	}
	if err := session.Context().Err(); err != nil {
		t.Fatalf("session ended after QX_PING 0: %v", context.Cause(session.Context()))
	}

	if _, err := conn.Write(record(appendPing(nil, Draft02.PingType, 0))); err != nil {
		t.Fatal(err)
	}
	<-session.Context().Done()
	var transportErr *TransportError
	if err := context.Cause(session.Context()); !errors.As(err, &transportErr) || transportErr.ErrorCode != ProtocolViolation {
		t.Fatalf("session ended with %v, want PROTOCOL_VIOLATION for a repeated sequence", err)
	}
}

func TestStreamBeyondLimitIsStreamLimitError(t *testing.T) {
	params := testParameters()
	params.InitialMaxStreamsBidi = 2
	session, conn := openRaw(t, Config{Parameters: params})
	// Server-initiated stream number 2 (ID 9) exceeds a limit of two.
	if _, err := conn.Write(record(appendStreamFrame(nil, 9, 0, []byte("x"), false))); err != nil {
		t.Fatal(err)
	}
	<-session.Context().Done()
	var transportErr *TransportError
	if err := context.Cause(session.Context()); !errors.As(err, &transportErr) || transportErr.ErrorCode != StreamLimitError {
		t.Fatalf("session ended with %v, want STREAM_LIMIT_ERROR", err)
	}
}

func TestConnectionLostWithoutClose(t *testing.T) {
	session, conn := openRaw(t, Config{Parameters: testParameters()})
	_ = conn.Close()
	<-session.Context().Done()
	if err := context.Cause(session.Context()); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("session ended with %v, want connection lost", err)
	}
}

func TestLargeWritesWithLargeRecordsComplete(t *testing.T) {
	params := testParameters()
	params.InitialMaxStreamDataBidiLocal = 4 << 20
	params.InitialMaxStreamDataBidiRemote = 4 << 20
	params.InitialMaxData = 16 << 20
	client, server := sessionPair(t, Config{Parameters: params}, Config{Parameters: params})
	go echo(server)
	roundTrip(t, client, bytes.Repeat([]byte("x"), 3<<20+17))
}

// A session that dies without a CONNECTION_CLOSE must end every operation that waits on it, with no
// deadline to rescue them.
func TestSessionLossFailsPendingOperations(t *testing.T) {
	config := Config{Parameters: testParameters()}
	config.Parameters.InitialMaxStreamsBidi = 1
	clientConn, serverConn := tcpPair(t)
	client, _ := openPair(t, clientConn, serverConn, config, config)

	// The server never reads or writes, so these streams wait for it.
	reading, err := client.OpenStreamSync(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	pending := map[string]chan error{
		"read":   make(chan error, 1),
		"write":  make(chan error, 1),
		"open":   make(chan error, 1),
		"accept": make(chan error, 1),
	}
	go func() {
		_, err := reading.Read(make([]byte, 1))
		pending["read"] <- err
	}()
	go func() {
		// More than the flow control window and the send buffer hold.
		_, err := reading.Write(make([]byte, 64<<20))
		pending["write"] <- err
	}()
	go func() {
		_, err := client.OpenStreamSync(context.Background())
		pending["open"] <- err
	}()
	go func() {
		_, err := client.AcceptStream(context.Background())
		pending["accept"] <- err
	}()
	// The test shows that every operation ends, not how quickly: one generous deadline covers it
	// all, so a loaded machine that is slow to schedule the goroutines does not fail it.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Close only once every operation is blocked on the session, so the test covers waking blocked
	// operations rather than ones that start after the session died. Each of these wait channels
	// has one kind of waiter, so a channel that is set means its operation took it and nothing has
	// woken it since.
	blocked := func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return reading.readNotify.ch != nil && reading.writeNotify.ch != nil &&
			client.outgoing[dirBidi].notify.ch != nil && client.incoming[dirBidi].notify.ch != nil
	}
	for !blocked() {
		select {
		case <-ctx.Done():
			t.Fatal("the operations never blocked on the session")
		case <-time.After(time.Millisecond):
		}
	}

	_ = serverConn.Close()

	for name, result := range pending {
		var err error
		select {
		case err = <-result:
		case <-ctx.Done():
			// select picks at random when both are ready, so check for a result once more.
			select {
			case err = <-result:
			default:
				t.Errorf("%s is still waiting after the session died", name)
				continue
			}
		}
		if !errors.Is(err, ErrConnectionLost) {
			t.Errorf("%s failed with %v, want connection lost", name, err)
		}
	}
	select {
	case <-reading.Context().Done():
	case <-ctx.Done():
	}
	if reading.Context().Err() == nil {
		t.Error("the stream context outlived the session")
	}
}

func TestZeroMaxRecordSizeIsTheDefault(t *testing.T) {
	if got := NewStreamConn(nil, 0).(*streamConn).maxRecordSize; got != DefaultMaxRecordSize {
		t.Errorf("NewStreamConn with 0 accepts %d-byte records, want %d", got, DefaultMaxRecordSize)
	}
	if got := NewMessageConn(nil, 0).(*messageConn).maxRecordSize; got != DefaultMaxRecordSize {
		t.Errorf("NewMessageConn with 0 accepts %d-byte records, want %d", got, DefaultMaxRecordSize)
	}
}
