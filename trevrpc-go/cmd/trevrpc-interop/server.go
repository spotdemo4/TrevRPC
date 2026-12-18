package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
	"trev.zip/llc/trevrpc/trevrpc-go/cmd/trevrpc-interop/interoppb"
	"trev.zip/llc/trevrpc/trevrpc-go/protovalidatetrevrpc"
)

type serverConfig struct {
	certFile string
	keyFile  string
	host     string
	port     string
	// webRoot is a directory served through the HTTP fallback, if set.
	webRoot string
	// dictionary is a compression dictionary file, if set.
	dictionary string
}

// listeningLine is the single JSON line printed once the server accepts
// connections. One UDP socket serves the QUIC protocols and one TCP socket
// the fallbacks.
type listeningLine struct {
	Native       int `json:"native"`
	HTTP3        int `json:"http3"`
	WebTransport int `json:"webtransport"`
	QMux         int `json:"qmux"`
	HTTP2        int `json:"http2"`
	WebSocket    int `json:"websocket"`
}

// runServer serves Echo over every transport until ctx is cancelled. It writes
// the listening line to out once the sockets are bound, and logs every server
// diagnostic to log: warnings and errors, and the debug ones that follow each
// connection and browser session (TLS handshake failures, session admission,
// upgrades and closes), so that a browser that cannot connect shows how far it
// got. None is logged per RPC, so they cannot skew the load benchmarks.
func runServer(ctx context.Context, config serverConfig, out, log io.Writer) error {
	certificate, err := tls.LoadX509KeyPair(config.certFile, config.keyFile)
	if err != nil {
		return fmt.Errorf("load certificate: %w", err)
	}
	compression, err := interopCompression(config.dictionary)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(log, &slog.HandlerOptions{Level: slog.LevelDebug}))
	listener, err := newServer(net.JoinHostPort(config.host, config.port), &tls.Config{Certificates: []tls.Certificate{certificate}}, config.webRoot, compression, logger)
	if err != nil {
		return err
	}
	defer closeQuietly(listener)

	udp := listener.Addr().(*net.UDPAddr).Port
	tcp := listener.TCPAddr().(*net.TCPAddr).Port
	line := listeningLine{Native: udp, HTTP3: udp, WebTransport: udp, QMux: tcp, HTTP2: tcp, WebSocket: tcp}
	if err := json.NewEncoder(out).Encode(line); err != nil {
		return err
	}
	return listener.Serve(ctx)
}

// newServer binds a listener for the Echo, UnreliableEcho, DroppableEcho, EditionsEcho, EarlyDataEcho and LiveBench services. Every browser session is
// admitted because browsers connect from arbitrary origins. A non-empty webRoot
// is served through the HTTP fallback on the same ports. The server's
// diagnostics go to logger.
func newServer(addr string, tlsConfig *tls.Config, webRoot string, compression *trevrpc.Compression, logger *slog.Logger) (*trevrpc.Listener, error) {
	server := trevrpc.NewServer()
	server.SetDiagnostics(trevrpc.LogDiagnostics(logger))
	options := server.Options()
	options.EnableHTTP = true
	options.EnableWebTransport = true
	options.WebTransportAdmission = func(trevrpc.AdmissionRequest) bool { return true }
	options.Compression = compression
	if webRoot != "" {
		options.HTTPFallback = http.FileServer(http.Dir(webRoot))
	}
	server.SetOptions(options)
	// Only the request types of ValidatedEcho and of ValidationBench's
	// Standard and Cel methods have rules; the other routes skip validation.
	server.SetValidator(protovalidatetrevrpc.New(nil))
	interoppb.RegisterEchoServer(server, echoServer{})
	interoppb.RegisterValidatedEchoServer(server, validatedEchoServer{})
	interoppb.RegisterEditionsEchoServer(server, editionsEchoServer{})
	interoppb.RegisterEarlyDataEchoServer(server, earlyDataEchoServer{})
	interoppb.RegisterValidationBenchServer(server, validationBenchServer{})
	interoppb.RegisterLiveBenchServer(server, liveBenchServer{})
	interoppb.RegisterUnreliableEchoServer(server, unreliableEchoServer{})
	interoppb.RegisterDroppableEchoServer(server, droppableEchoServer{})
	interoppb.RegisterCompressedEchoServer(server, compressedEchoServer{})
	// RefusingEcho is registered by hand, without the stream compression its
	// schema allows, as a server built from a schema without it would be.
	trevrpc.RegisterClientStreaming(server, interoppb.RefusingEcho_ClientStream_FullMethodName,
		func() *interoppb.EchoRequest { return &interoppb.EchoRequest{} }, echoServer{}.ClientStream)
	// EarlyDataEcho runs from 0-RTT early data; every other call waits for
	// the handshake.
	return trevrpc.Listen(addr, server, trevrpc.ListenOptions{TLSConfig: tlsConfig, EarlyData: true})
}

// echoServer implements the behavior table in interop/README.md.
type echoServer struct{}

// validatedEchoServer implements ValidatedEcho, whose requests the server's
// validator checks before they reach it.
type validatedEchoServer struct{}

func (validatedEchoServer) Unary(_ context.Context, request *interoppb.ValidatedRequest) (*interoppb.EchoResponse, error) {
	return echoMessage(request), nil
}

func (validatedEchoServer) ClientStream(_ context.Context, requests trevrpc.MessageStream[*interoppb.ValidatedRequest]) (*interoppb.EchoResponse, error) {
	return concatenateMessages(requests)
}

// validationBenchServer implements ValidationBench, whose methods differ only
// in the rules of their request types, which the server's validator checks
// before they reach it.
type validationBenchServer struct{}

func (validationBenchServer) Unary(_ context.Context, request *interoppb.BenchRequest) (*interoppb.EchoResponse, error) {
	return echoMessage(request), nil
}

func (validationBenchServer) ClientStream(_ context.Context, requests trevrpc.MessageStream[*interoppb.BenchRequest]) (*interoppb.EchoResponse, error) {
	return concatenateMessages(requests)
}

func (validationBenchServer) StandardUnary(_ context.Context, request *interoppb.StandardBenchRequest) (*interoppb.EchoResponse, error) {
	return echoMessage(request), nil
}

func (validationBenchServer) StandardClientStream(_ context.Context, requests trevrpc.MessageStream[*interoppb.StandardBenchRequest]) (*interoppb.EchoResponse, error) {
	return concatenateMessages(requests)
}

func (validationBenchServer) CelUnary(_ context.Context, request *interoppb.CelBenchRequest) (*interoppb.EchoResponse, error) {
	return echoMessage(request), nil
}

func (validationBenchServer) CelClientStream(_ context.Context, requests trevrpc.MessageStream[*interoppb.CelBenchRequest]) (*interoppb.EchoResponse, error) {
	return concatenateMessages(requests)
}

// messageRequest is a request type with a message field to echo.
type messageRequest interface{ GetMessage() string }

// echoMessage answers a unary request as Echo.Unary does: {message, index 0}.
func echoMessage(request messageRequest) *interoppb.EchoResponse {
	return &interoppb.EchoResponse{Message: request.GetMessage()}
}

// concatenateMessages answers a client stream as Echo.ClientStream does: the
// concatenation of every request's message, and how many there were.
func concatenateMessages[T messageRequest](requests trevrpc.MessageStream[T]) (*interoppb.EchoResponse, error) {
	var message strings.Builder
	var count uint32
	for request, err := range trevrpc.Messages(requests) {
		if err != nil {
			return nil, err
		}
		message.WriteString(request.GetMessage())
		count++
	}
	return &interoppb.EchoResponse{Message: message.String(), Index: count}, nil
}

// retryDelay is the delay of the RetryInfo that a ResourceExhausted failure
// carries.
const retryDelay = 1500 * time.Millisecond

func failure(request *interoppb.EchoRequest) error {
	status := trevrpc.NewStatus(trevrpc.CodeFromUint32(request.FailCode), request.FailMessage)
	if status.Code == trevrpc.CodeResourceExhausted {
		status = status.WithRetryDelay(retryDelay)
	}
	return status
}

// headerKey is the request metadata key that asks for response headers.
const headerKey = "interop-header"

// trailerKey is the trailing metadata key of the answer to headerKey.
const trailerKey = "interop-trailer"

// answerHeader sets the response header and the trailing metadata that answer
// the interop-header request metadata of ctx, if any.
func answerHeader(ctx context.Context) error {
	value, ok := trevrpc.RequestMetadataFromContext(ctx)[headerKey]
	if !ok {
		return nil
	}
	if err := trevrpc.SetResponseHeader(ctx, headerKey, value); err != nil {
		return err
	}
	return trevrpc.SetResponseMetadata(ctx, trailerKey, value)
}

// transportKey is the request metadata key that asks for the transport the
// call arrived over, which the trailing metadata of the same key answers.
const transportKey = "interop-transport"

// answerTransport sets the trailing metadata that answers the
// interop-transport request metadata of ctx, if any.
func answerTransport(ctx context.Context) error {
	if _, ok := trevrpc.RequestMetadataFromContext(ctx)[transportKey]; !ok {
		return nil
	}
	info, _ := trevrpc.HandlerContextFromContext(ctx)
	return trevrpc.SetResponseMetadata(ctx, transportKey, []byte(info.Transport))
}

// priorityKey is the request metadata key that asks for the priority the call
// arrived with, which the trailing metadata of the same key answers.
const priorityKey = "interop-priority"

// answerPriority sets the trailing metadata that answers the interop-priority
// request metadata of ctx, if any: "u=<urgency>", followed by ", i" for an
// incremental call, or "none" for a request without a priority.
func answerPriority(ctx context.Context) error {
	if _, ok := trevrpc.RequestMetadataFromContext(ctx)[priorityKey]; !ok {
		return nil
	}
	return trevrpc.SetResponseMetadata(ctx, priorityKey, []byte(callPriority(ctx)))
}

// callPriority is the latest priority the client of the call in ctx sent, in
// its REQUEST or in a PRIORITY_UPDATE, as the handler reads it now:
// "u=<urgency>", followed by ", i" for an incremental call, or "none" for a
// call without a priority.
func callPriority(ctx context.Context) string {
	urgency, incremental, ok := trevrpc.RequestPriority(ctx)
	if !ok {
		return "none"
	}
	answer := fmt.Sprintf("u=%d", urgency)
	if incremental {
		answer += ", i"
	}
	return answer
}

// priorityUpdateKey is the request metadata key that asks Echo.ServerStream
// and Echo.Bidi to answer with the call's priority as it changes. Its value is
// the priority Echo.ServerStream waits for.
const priorityUpdateKey = "interop-priority-update"

// Echo.ServerStream with priorityUpdateKey waits at most priorityUpdateWait
// for the priority it names, reading the call's priority every
// priorityUpdatePoll.
const (
	priorityUpdateWait = 5 * time.Second
	priorityUpdatePoll = 2 * time.Millisecond
)

// priorityUpdateEcho is Echo.ServerStream with priorityUpdateKey: it sends the
// call's priority, waits until the priority reads want, and sends the priority
// then.
type priorityUpdateEcho struct {
	ctx  context.Context
	want string
	sent uint32
}

func (s *priorityUpdateEcho) Recv() (*interoppb.EchoResponse, error) {
	switch s.sent {
	case 0:
	case 1:
		s.awaitPriority()
	default:
		return nil, io.EOF
	}
	response := &interoppb.EchoResponse{Message: callPriority(s.ctx), Index: s.sent}
	s.sent++
	return response, nil
}

// awaitPriority returns once the call's priority reads want, after
// priorityUpdateWait, or once the call ends, whichever comes first.
func (s *priorityUpdateEcho) awaitPriority() {
	deadline := time.NewTimer(priorityUpdateWait)
	defer deadline.Stop()
	poll := time.NewTicker(priorityUpdatePoll)
	defer poll.Stop()
	for callPriority(s.ctx) != s.want {
		select {
		case <-poll.C:
		case <-deadline.C:
			return
		case <-s.ctx.Done():
			return
		}
	}
}

func (*priorityUpdateEcho) Close() error { return nil }

func (echoServer) Unary(ctx context.Context, request *interoppb.EchoRequest) (*interoppb.EchoResponse, error) {
	if request.FailCode != 0 {
		return nil, failure(request)
	}
	if err := answerHeader(ctx); err != nil {
		return nil, err
	}
	if err := answerTransport(ctx); err != nil {
		return nil, err
	}
	if err := answerPriority(ctx); err != nil {
		return nil, err
	}
	suffix := trevrpc.RequestMetadataFromContext(ctx)["interop-suffix"]
	return &interoppb.EchoResponse{Message: request.Message + string(suffix)}, nil
}

func (echoServer) ClientStream(ctx context.Context, requests trevrpc.MessageStream[*interoppb.EchoRequest]) (*interoppb.EchoResponse, error) {
	var message strings.Builder
	var count uint32
	for request, err := range trevrpc.Messages(requests) {
		if err != nil {
			return nil, err
		}
		if request.FailCode != 0 {
			return nil, failure(request)
		}
		message.WriteString(request.Message)
		count++
	}
	if err := answerHeader(ctx); err != nil {
		return nil, err
	}
	return &interoppb.EchoResponse{Message: message.String(), Index: count}, nil
}

func (echoServer) ServerStream(ctx context.Context, request *interoppb.EchoRequest) (trevrpc.MessageStream[*interoppb.EchoResponse], error) {
	if err := answerHeader(ctx); err != nil {
		return nil, err
	}
	if want, ok := trevrpc.RequestMetadataFromContext(ctx)[priorityUpdateKey]; ok {
		return &priorityUpdateEcho{ctx: ctx, want: string(want)}, nil
	}
	return &countedEcho{request: request}, nil
}

// countedEcho yields request.Count echoes and then ends with the requested status.
type countedEcho struct {
	request *interoppb.EchoRequest
	sent    uint32
}

func (s *countedEcho) Recv() (*interoppb.EchoResponse, error) {
	if s.sent < s.request.Count {
		response := &interoppb.EchoResponse{Message: s.request.Message, Index: s.sent}
		s.sent++
		return response, nil
	}
	if s.request.FailCode != 0 {
		return nil, failure(s.request)
	}
	return nil, io.EOF
}

func (*countedEcho) Close() error { return nil }

func (echoServer) Bidi(ctx context.Context, requests trevrpc.MessageStream[*interoppb.EchoRequest]) (trevrpc.MessageStream[*interoppb.EchoResponse], error) {
	if err := answerHeader(ctx); err != nil {
		return nil, err
	}
	_, reportPriority := trevrpc.RequestMetadataFromContext(ctx)[priorityUpdateKey]
	return &bidiEcho{ctx: ctx, requests: requests, reportPriority: reportPriority}, nil
}

// bidiEcho answers each request in order, with max(count, 1) echoes, and ends
// when the requests end. With reportPriority, it ignores the requests' fields
// and answers each with one response that carries the call's priority as it
// read the request.
type bidiEcho struct {
	ctx            context.Context
	requests       trevrpc.MessageStream[*interoppb.EchoRequest]
	reportPriority bool
	// message is what the echoes of the current request carry.
	message string
	// index is the number of the request being answered, counting from 0.
	index uint32
	// current is the request being answered, and pending how many more echoes
	// of it are to be sent.
	current *interoppb.EchoRequest
	pending uint32
}

func (s *bidiEcho) Recv() (*interoppb.EchoResponse, error) {
	if s.pending == 0 {
		request, err := s.requests.Recv()
		if err != nil {
			return nil, err
		}
		if s.current != nil {
			s.index++
		}
		s.current = request
		if s.reportPriority {
			s.pending, s.message = 1, callPriority(s.ctx)
		} else {
			if request.FailCode != 0 {
				return nil, failure(request)
			}
			s.pending, s.message = max(request.Count, 1), request.Message
		}
	}
	s.pending--
	return &interoppb.EchoResponse{Message: s.message, Index: s.index}, nil
}

func (s *bidiEcho) Close() error { return s.requests.Close() }

// Trailing metadata keys of UnreliableEcho.Bidi.
const (
	receivedKey          = "interop-received"
	datagramsReceivedKey = "interop-datagrams-received"
)

// unreliableEchoServer implements UnreliableEcho in interop/README.md.
type unreliableEchoServer struct{}

func (unreliableEchoServer) Bidi(ctx context.Context, requests trevrpc.MessageStream[*interoppb.EchoRequest]) (trevrpc.MessageStream[*interoppb.EchoResponse], error) {
	if err := answerHeader(ctx); err != nil {
		return nil, err
	}
	return &countingEcho{ctx: ctx, requests: requests, arrivedKey: datagramsReceivedKey, arrived: trevrpc.HandlerContext.RequestDatagrams}, nil
}

// countingEcho answers each request with request.count echoes, in order, and
// ends with the number of requests received, and how many of them arrived on
// the unreliable path (datagrams or message streams), in its trailing
// metadata. A request that asks for it first supersedes the responses still
// being written, when supersede is set.
type countingEcho struct {
	ctx      context.Context
	requests trevrpc.MessageStream[*interoppb.EchoRequest]
	// supersede makes request.supersede take effect.
	supersede bool
	// arrivedKey is the trailing metadata key of the number of requests that
	// arrived on the unreliable path, which arrived counts.
	arrivedKey string
	arrived    func(trevrpc.HandlerContext) int64
	current    *interoppb.EchoRequest
	sent       uint32
	received   int
}

func (s *countingEcho) Recv() (*interoppb.EchoResponse, error) {
	for {
		if s.current != nil && s.sent < s.current.Count {
			response := &interoppb.EchoResponse{Message: s.current.Message, Index: s.sent}
			s.sent++
			return response, nil
		}
		request, err := s.requests.Recv()
		if errors.Is(err, io.EOF) {
			if err := s.setTrailers(); err != nil {
				return nil, err
			}
			return nil, io.EOF
		}
		if err != nil {
			return nil, err
		}
		s.received++
		s.current, s.sent = request, 0
		if !s.supersede {
			continue
		}
		// The runtime has taken every earlier response from this stream, so
		// the ones still being written are exactly those to supersede.
		if request.Supersede {
			if err := trevrpc.SupersedeResponses(s.ctx, supersedeFilters(request)...); err != nil {
				return nil, err
			}
		}
		// The runtime takes the responses that follow right as Recv returns
		// them, so they take these options.
		options := trevrpc.MessageOptions{Group: request.Group, Layer: uint8(min(request.Layer, 255))}
		if request.Urgency != nil {
			options.Priority = trevrpc.MessageUrgency(uint8(min(request.GetUrgency(), 255)))
		}
		if err := trevrpc.SetMessageOptions(s.ctx, options); err != nil {
			return nil, err
		}
	}
}

// supersedeFilters returns the filters a superseding DroppableEcho request
// asks for: none, which supersedes every response, unless it sets
// supersede_before_group or supersede_from_layer.
func supersedeFilters(request *interoppb.EchoRequest) []trevrpc.SupersedeFilter {
	var filters []trevrpc.SupersedeFilter
	if request.SupersedeBeforeGroup != 0 {
		filters = append(filters, trevrpc.BeforeGroup(request.SupersedeBeforeGroup))
	}
	if request.SupersedeFromLayer != 0 {
		filters = append(filters, trevrpc.FromLayer(uint8(min(request.SupersedeFromLayer, 255))))
	}
	return filters
}

// setTrailers sets the trailing metadata of a request stream that ended.
func (s *countingEcho) setTrailers() error {
	var arrived int64
	if info, ok := trevrpc.HandlerContextFromContext(s.ctx); ok {
		arrived = s.arrived(info)
	}
	if err := trevrpc.SetResponseMetadata(s.ctx, receivedKey, []byte(strconv.Itoa(s.received))); err != nil {
		return err
	}
	return trevrpc.SetResponseMetadata(s.ctx, s.arrivedKey, []byte(strconv.FormatInt(arrived, 10)))
}

func (s *countingEcho) Close() error { return s.requests.Close() }

// messageStreamsReceivedKey is the trailing metadata key of DroppableEcho.Bidi,
// next to receivedKey.
const messageStreamsReceivedKey = "interop-message-streams-received"

// droppableEchoServer implements DroppableEcho in interop/README.md.
type droppableEchoServer struct{}

func (droppableEchoServer) Bidi(ctx context.Context, requests trevrpc.MessageStream[*interoppb.EchoRequest]) (trevrpc.MessageStream[*interoppb.EchoResponse], error) {
	if err := answerHeader(ctx); err != nil {
		return nil, err
	}
	return &countingEcho{ctx: ctx, requests: requests, supersede: true, arrivedKey: messageStreamsReceivedKey, arrived: trevrpc.HandlerContext.RequestMessageStreams}, nil
}

// streamCompressedReceivedKey is the trailing metadata key of the streaming
// methods of CompressedEcho.
const streamCompressedReceivedKey = "interop-stream-compressed-received"

// fieldCompressedReceivedKey is the trailing metadata key next to
// streamCompressedReceivedKey that a server that implements field compression
// sets: how many of those requests arrived field-compressed.
const fieldCompressedReceivedKey = "interop-field-compressed-received"

// plainCompressedReceivedKey is the trailing metadata key of
// CompressedEcho.Plain.
const plainCompressedReceivedKey = "interop-plain-compressed-received"

// compressedEchoServer implements CompressedEcho in interop/README.md: Echo's
// Bidi and ClientStream, headers included, reporting how many requests arrived
// stream-compressed and field-compressed, and Plain, reporting whether its request arrived
// compressed without a dictionary.
type compressedEchoServer struct{}

func (compressedEchoServer) Unary(ctx context.Context, request *interoppb.EchoRequest) (*interoppb.EchoResponse, error) {
	return echoServer{}.Unary(ctx, request)
}

func (compressedEchoServer) Plain(ctx context.Context, request *interoppb.PlainMessage) (*interoppb.PlainMessage, error) {
	received := "0"
	if info, ok := trevrpc.HandlerContextFromContext(ctx); ok && info.PlainCompressedRequests() > 0 {
		received = "1"
	}
	if err := trevrpc.SetResponseMetadata(ctx, plainCompressedReceivedKey, []byte(received)); err != nil {
		return nil, err
	}
	return &interoppb.PlainMessage{Text: request.GetText()}, nil
}

func (compressedEchoServer) ClientStream(ctx context.Context, requests trevrpc.MessageStream[*interoppb.EchoRequest]) (*interoppb.EchoResponse, error) {
	response, err := echoServer{}.ClientStream(ctx, requests)
	if err != nil {
		return nil, err
	}
	if err := setStreamCompressedReceived(ctx); err != nil {
		return nil, err
	}
	return response, nil
}

func (compressedEchoServer) Bidi(ctx context.Context, requests trevrpc.MessageStream[*interoppb.EchoRequest]) (trevrpc.MessageStream[*interoppb.EchoResponse], error) {
	responses, err := echoServer{}.Bidi(ctx, requests)
	if err != nil {
		return nil, err
	}
	return &compressedEcho{ctx: ctx, responses: responses}, nil
}

// compressedEcho is an Echo.Bidi response stream that sets the counts of
// stream-compressed and field-compressed requests in its trailing metadata when
// the requests end.
type compressedEcho struct {
	ctx       context.Context
	responses trevrpc.MessageStream[*interoppb.EchoResponse]
}

func (s *compressedEcho) Recv() (*interoppb.EchoResponse, error) {
	response, err := s.responses.Recv()
	if errors.Is(err, io.EOF) {
		if err := setStreamCompressedReceived(s.ctx); err != nil {
			return nil, err
		}
	}
	return response, err
}

func (s *compressedEcho) Close() error { return s.responses.Close() }

// setStreamCompressedReceived sets the counts of the call's requests that
// arrived stream-compressed, and of those that arrived field-compressed, in its
// trailing metadata.
func setStreamCompressedReceived(ctx context.Context) error {
	var received, fields int64
	if info, ok := trevrpc.HandlerContextFromContext(ctx); ok {
		received, fields = info.StreamCompressedRequests(), info.FieldCompressedRequests()
	}
	if err := trevrpc.SetResponseMetadata(ctx, streamCompressedReceivedKey, []byte(strconv.FormatInt(received, 10))); err != nil {
		return err
	}
	return trevrpc.SetResponseMetadata(ctx, fieldCompressedReceivedKey, []byte(strconv.FormatInt(fields, 10)))
}
