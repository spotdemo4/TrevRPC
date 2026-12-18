package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate"
	"google.golang.org/protobuf/proto"
	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
	"trev.zip/llc/trevrpc/trevrpc-go/cmd/trevrpc-interop/interoppb"
)

const scenarioTimeout = 10 * time.Second

// connectionConfig holds the flags of the subcommands that dial a server.
type connectionConfig struct {
	addr       string
	caFile     string
	serverName string
	transport  string
	tcpAddr    string
}

// register defines the connection flags. transportUsage describes the values
// --transport accepts.
func (c *connectionConfig) register(flags *flag.FlagSet, transportUsage string) {
	flags.StringVar(&c.addr, "addr", "", "server host:port")
	flags.StringVar(&c.caFile, "ca", "", "trusted server certificate PEM file")
	flags.StringVar(&c.serverName, "server-name", "localhost", "TLS server name")
	flags.StringVar(&c.transport, "transport", "quic", transportUsage)
	flags.StringVar(&c.tcpAddr, "tcp-addr", "", "server TCP host:port (defaults to --addr)")
}

// check reports a usage error for a missing address or CA, or for a transport
// that is not one of allowed. command names the subcommand in the message.
func (c *connectionConfig) check(command string, allowed ...string) error {
	if c.addr == "" || c.caFile == "" {
		return fmt.Errorf("%s: --addr and --ca are required", command)
	}
	if !slices.Contains(allowed, c.transport) {
		return fmt.Errorf("%s: unknown --transport %q", command, c.transport)
	}
	return nil
}

// dial connects to the server with the configured trust and transport policy.
// options carries any further settings; its TLS, transport and TCP address
// fields are overwritten. The context bounds the dial only.
func (c *connectionConfig) dial(ctx context.Context, options trevrpc.DialOptions) (*trevrpc.Channel, error) {
	return c.dialAddr(ctx, c.addr, options, nil)
}

// dialAddr is dial to addr, whose TLS sessions go to sessions, or to a cache
// of the channel's own for nil.
func (c *connectionConfig) dialAddr(ctx context.Context, addr string, options trevrpc.DialOptions, sessions tls.ClientSessionCache) (*trevrpc.Channel, error) {
	ca, err := os.ReadFile(c.caFile)
	if err != nil {
		return nil, fmt.Errorf("read CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("CA file %s contains no certificates", c.caFile)
	}
	options.TLSConfig = &tls.Config{RootCAs: roots, ServerName: c.serverName, ClientSessionCache: sessions}
	options.Transport = transportPolicies[c.transport]
	options.TCPAddr = c.tcpAddr
	dialCtx, cancel := context.WithTimeout(ctx, scenarioTimeout)
	defer cancel()
	channel, err := trevrpc.Dial(dialCtx, addr, options)
	if err != nil {
		if !isConnectFailure(err) {
			return nil, err
		}
		return nil, fmt.Errorf("could not connect to %s: %w", addr, err)
	}
	return channel, nil
}

// isConnectFailure reports whether a Dial error is the network connect
// failing or running out of time, after which bench/run.py runs a bench
// client again. Anything else, such as an InvalidArgument for a malformed
// address or option, fails the same way every time.
func isConnectFailure(err error) bool {
	switch trevrpc.StatusFromError(err).Code {
	case trevrpc.CodeUnavailable, trevrpc.CodeDeadlineExceeded, trevrpc.CodeCancelled:
		return true
	default:
		return false
	}
}

type clientConfig struct {
	connectionConfig
	expectTransport string
	// earlyAddr is the address of the relay through which the early-data
	// scenario resumes a session over QUIC, if set.
	earlyAddr string
	// dictionary is a compression dictionary file, if set.
	dictionary string
	// scenarios is the --scenarios list, and selected the scenarios it names,
	// or nil to run every scenario.
	scenarios string
	selected  map[string]bool
}

// checkScenarios parses --scenarios, rejecting names that are not
// scenarios. An empty list selects every scenario.
func (c *clientConfig) checkScenarios() error {
	if c.scenarios == "" {
		return nil
	}
	known := make(map[string]bool, len(scenarios))
	for _, s := range scenarios {
		known[s.name] = true
	}
	c.selected = make(map[string]bool)
	for name := range strings.SplitSeq(c.scenarios, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if !known[name] {
			return fmt.Errorf("client: unknown scenario %q in --scenarios", name)
		}
		c.selected[name] = true
	}
	return nil
}

// interopMessageTypes are the message types the interop compression
// dictionary compresses.
var interopMessageTypes = []string{"trevrpc.interop.v1.EchoRequest", "trevrpc.interop.v1.EchoResponse"}

// interopCompression reads the dictionary file at path into a Compression
// for the Echo messages, or returns nil for no path.
func interopCompression(path string) (*trevrpc.Compression, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read dictionary: %w", err)
	}
	return &trevrpc.Compression{Dictionaries: []trevrpc.Dictionary{{Data: data, Messages: interopMessageTypes}}}, nil
}

var transportPolicies = map[string]trevrpc.TransportPolicy{
	"quic": trevrpc.TransportQUICOnly,
	"tcp":  trevrpc.TransportTCPOnly,
	"auto": trevrpc.TransportAuto,
}

// scenarioEnv is what a scenario runs against.
type scenarioEnv struct {
	echo       *interoppb.EchoClient
	unreliable *interoppb.UnreliableEchoClient
	droppable  *interoppb.DroppableEchoClient
	compressed *interoppb.CompressedEchoClient
	refusing   *interoppb.RefusingEchoClient
	validated  *interoppb.ValidatedEchoClient
	editions   *interoppb.EditionsEchoClient
	// channel is the channel the clients above call on.
	channel *trevrpc.Channel
	// dialEarly opens a QUIC channel with early data through the relay of
	// --early-addr, whose TLS sessions go to sessions, or is nil without one.
	dialEarly func(ctx context.Context, sessions tls.ClientSessionCache) (*trevrpc.Channel, error)
	// transport is the transport of the connection.
	transport trevrpc.TransportKind
	// currentTransport returns the transport of the channel's connection now,
	// "" while it reconnects.
	currentTransport func() trevrpc.TransportKind
	// datagramFrames reports how many QUIC DATAGRAM frames the connection has
	// received, or is nil when the client does not watch for them.
	datagramFrames func() uint64
	// dial opens another channel to the server, like the scenarios' own.
	dial func(context.Context, trevrpc.DialOptions) (*trevrpc.Channel, error)
}

// scenario is one named call from interop/README.md.
type scenario struct {
	name string
	run  func(context.Context, *scenarioEnv) error
}

// runClient runs the selected scenarios against a server over the configured
// transport and prints "ok <name>" or "fail <name>: <reason>" for each, and
// "skip <name>: <reason>" for the others. It reports whether all the
// scenarios it ran passed.
func runClient(ctx context.Context, config clientConfig, out io.Writer) (bool, error) {
	// Over QUIC alone, the connection is watched for DATAGRAM frames, which
	// proves that the server's datagram messages arrived.
	var dialOptions trevrpc.DialOptions
	var frames *wireCounter
	if config.transport == "quic" {
		frames = new(wireCounter)
		dialOptions.QUICConfig = frames.quicConfig()
	}
	compression, err := interopCompression(config.dictionary)
	if err != nil {
		return false, err
	}
	dialOptions.Compression = compression
	channel, err := config.dial(ctx, dialOptions)
	if err != nil {
		return false, err
	}
	defer closeQuietly(channel)
	if want := config.expectTransport; want != "" && string(channel.Transport()) != want {
		return false, fmt.Errorf("connected over %s, want %s", channel.Transport(), want)
	}
	env := &scenarioEnv{
		echo:             interoppb.NewEchoClient(channel),
		unreliable:       interoppb.NewUnreliableEchoClient(channel),
		droppable:        interoppb.NewDroppableEchoClient(channel),
		compressed:       interoppb.NewCompressedEchoClient(channel),
		refusing:         interoppb.NewRefusingEchoClient(channel),
		validated:        interoppb.NewValidatedEchoClient(channel),
		editions:         interoppb.NewEditionsEchoClient(channel),
		channel:          channel,
		transport:        channel.Transport(),
		currentTransport: channel.Transport,
		dial: func(ctx context.Context, options trevrpc.DialOptions) (*trevrpc.Channel, error) {
			options.Compression = compression
			return config.dial(ctx, options)
		},
	}
	if frames != nil {
		env.datagramFrames = frames.datagramFrames.Load
	}
	if config.earlyAddr != "" {
		early := config.connectionConfig
		early.transport = "quic"
		env.dialEarly = func(ctx context.Context, sessions tls.ClientSessionCache) (*trevrpc.Channel, error) {
			return early.dialAddr(ctx, config.earlyAddr, trevrpc.DialOptions{Compression: compression, EarlyData: true}, sessions)
		}
	}
	return runScenarios(ctx, env, config.selected, out)
}

// runScenarios runs the selected scenarios, or every one for a nil
// selection, and prints "skip <name>: ..." for the others, such as those
// the server does not support.
func runScenarios(ctx context.Context, env *scenarioEnv, selected map[string]bool, out io.Writer) (bool, error) {
	passed := true
	for _, s := range scenarios {
		if selected != nil && !selected[s.name] {
			if _, err := fmt.Fprintf(out, "skip %s: not in --scenarios\n", s.name); err != nil {
				return false, fmt.Errorf("write result: %w", err)
			}
			continue
		}
		scenarioCtx, cancel := context.WithTimeout(ctx, scenarioTimeout)
		err := s.run(scenarioCtx, env)
		cancel()
		line := "ok " + s.name
		if err != nil {
			passed = false
			line = fmt.Sprintf("fail %s: %v", s.name, err)
		}
		if _, err := fmt.Fprintln(out, line); err != nil {
			return false, fmt.Errorf("write result: %w", err)
		}
	}
	return passed, nil
}

var scenarios = []scenario{
	{"unary", func(ctx context.Context, env *scenarioEnv) error {
		c := env.echo
		response, err := c.Unary(ctx, &interoppb.EchoRequest{Message: "hello"})
		if err != nil {
			return err
		}
		return expectResponse(response, "hello", 0)
	}},
	{"unary-metadata", func(ctx context.Context, env *scenarioEnv) error {
		c := env.echo
		response, err := c.Unary(ctx, &interoppb.EchoRequest{Message: "hello"}, trevrpc.WithMetadata("interop-suffix", []byte("!")))
		if err != nil {
			return err
		}
		return expectResponse(response, "hello!", 0)
	}},
	{"unary-error", func(ctx context.Context, env *scenarioEnv) error {
		c := env.echo
		_, err := c.Unary(ctx, &interoppb.EchoRequest{FailCode: 5, FailMessage: "missing"})
		return expectStatus(err, trevrpc.CodeNotFound, "missing")
	}},
	{"unary-retry-delay", runUnaryRetryDelay},
	{"unary-large", func(ctx context.Context, env *scenarioEnv) error {
		c := env.echo
		message := strings.Repeat("x", 1<<20)
		response, err := c.Unary(ctx, &interoppb.EchoRequest{Message: message})
		if err != nil {
			return err
		}
		return expectResponse(response, message, 0)
	}},
	{"client-stream", func(ctx context.Context, env *scenarioEnv) error {
		c := env.echo
		call, err := c.ClientStream(ctx)
		if err != nil {
			return err
		}
		defer closeQuietly(call)
		for _, message := range []string{"a", "b", "c"} {
			if err := call.Send(&interoppb.EchoRequest{Message: message}); err != nil {
				return err
			}
		}
		response, err := call.CloseAndRecv()
		if err != nil {
			return err
		}
		return expectResponse(response, "abc", 3)
	}},
	{"server-stream", func(ctx context.Context, env *scenarioEnv) error {
		c := env.echo
		stream, err := c.ServerStream(ctx, &interoppb.EchoRequest{Message: "s", Count: 3})
		if err != nil {
			return err
		}
		defer closeQuietly(stream)
		if err := expectEchoes(stream, "s", 3); err != nil {
			return err
		}
		return expectEnd(stream)
	}},
	{"server-stream-error", func(ctx context.Context, env *scenarioEnv) error {
		c := env.echo
		stream, err := c.ServerStream(ctx, &interoppb.EchoRequest{Message: "s", Count: 2, FailCode: 9, FailMessage: "stop"})
		if err != nil {
			return err
		}
		defer closeQuietly(stream)
		if err := expectEchoes(stream, "s", 2); err != nil {
			return err
		}
		_, err = stream.Recv()
		return expectStatus(err, trevrpc.CodeFailedPrecondition, "stop")
	}},
	{"bidi", func(ctx context.Context, env *scenarioEnv) error {
		c := env.echo
		call, err := c.Bidi(ctx)
		if err != nil {
			return err
		}
		defer closeQuietly(call)
		for index, message := range []string{"1", "2", "3"} {
			if err := call.Send(&interoppb.EchoRequest{Message: message}); err != nil {
				return err
			}
			response, err := call.Recv()
			if err != nil {
				return err
			}
			if err := expectResponse(response, message, uint32(index)); err != nil {
				return err
			}
		}
		if err := call.CloseSend(); err != nil {
			return err
		}
		return expectEnd(call)
	}},
	{"bidi-error", func(ctx context.Context, env *scenarioEnv) error {
		c := env.echo
		call, err := c.Bidi(ctx)
		if err != nil {
			return err
		}
		defer closeQuietly(call)
		if err := call.Send(&interoppb.EchoRequest{Message: "1"}); err != nil {
			return err
		}
		response, err := call.Recv()
		if err != nil {
			return err
		}
		if err := expectResponse(response, "1", 0); err != nil {
			return err
		}
		// The server may end the call before this send returns; the send then
		// reports the same status.
		if err := call.Send(&interoppb.EchoRequest{FailCode: 10, FailMessage: "abort"}); err != nil {
			if err := expectStatus(err, trevrpc.CodeAborted, "abort"); err != nil {
				return err
			}
		}
		_, err = call.Recv()
		return expectStatus(err, trevrpc.CodeAborted, "abort")
	}},
	{"unary-headers", func(ctx context.Context, env *scenarioEnv) error {
		c := env.echo
		var headers, trailers trevrpc.Metadata
		response, err := c.Unary(ctx, &interoppb.EchoRequest{Message: "hello"},
			trevrpc.WithMetadata("interop-header", []byte("h")),
			trevrpc.CaptureResponseHeaders(&headers),
			trevrpc.CaptureResponseMetadata(&trailers),
		)
		if err != nil {
			return err
		}
		if err := expectResponse(response, "hello", 0); err != nil {
			return err
		}
		if err := expectMetadata("headers", headers, "interop-header", "h"); err != nil {
			return err
		}
		return expectMetadata("trailing metadata", trailers, "interop-trailer", "h")
	}},
	{"server-stream-headers", func(ctx context.Context, env *scenarioEnv) error {
		c := env.echo
		stream, err := c.ServerStream(ctx, &interoppb.EchoRequest{Message: "s", Count: 2}, trevrpc.WithMetadata("interop-header", []byte("h")))
		if err != nil {
			return err
		}
		defer closeQuietly(stream)
		headers, err := stream.Headers()
		if err != nil {
			return fmt.Errorf("headers: %w", err)
		}
		if err := expectMetadata("headers", headers, "interop-header", "h"); err != nil {
			return err
		}
		if err := expectEchoes(stream, "s", 2); err != nil {
			return err
		}
		if err := expectEnd(stream); err != nil {
			return err
		}
		status, ok := stream.TerminalStatus()
		if !ok {
			return errors.New("no terminal status after the end of the stream")
		}
		return expectMetadata("trailing metadata", status.Metadata, "interop-trailer", "h")
	}},
	{"unreliable", runUnreliable},
	{"droppable", runDroppable},
	{"droppable-tagged", runDroppableTagged},
	{"compressed", runCompressed},
	{"compressed-stream", runCompressedStream},
	{"refused-stream", runRefusedStream},
	{"compressed-plain", runCompressedPlain},
	{"connection-metadata", runConnectionMetadata},
	{"validation", runValidation},
	{"transport", runTransport},
	{"priority", runPriority},
	{"priority-update", runPriorityUpdate},
	{"editions", runEditions},
	{"early-data", runEarlyData},
}

// runPriorityUpdate is the priority-update scenario: a server-streaming call
// and a bidirectional one change their priority while they run, and the
// server reads back the priority before and after the change.
func runPriorityUpdate(ctx context.Context, env *scenarioEnv) error {
	options := []trevrpc.CallOption{
		trevrpc.WithPriority(6, true),
		trevrpc.WithMetadata("interop-priority-update", []byte("u=1")),
	}
	stream, err := env.echo.ServerStream(ctx, &interoppb.EchoRequest{},
		append(options, trevrpc.WithPriorityUpdates())...)
	if err != nil {
		return fmt.Errorf("server stream: %w", err)
	}
	defer closeQuietly(stream)
	if err := expectPriority(stream, "u=6, i", 0); err != nil {
		return fmt.Errorf("server stream: %w", err)
	}
	stream.SetPriority(1, false)
	if err := expectPriority(stream, "u=1", 1); err != nil {
		return fmt.Errorf("server stream: %w", err)
	}
	if err := expectEnd(stream); err != nil {
		return fmt.Errorf("server stream: %w", err)
	}

	bidi, err := env.echo.Bidi(ctx, options...)
	if err != nil {
		return fmt.Errorf("bidi: %w", err)
	}
	defer closeQuietly(bidi)
	if err := bidi.Send(&interoppb.EchoRequest{Message: "a"}); err != nil {
		return fmt.Errorf("bidi: send a: %w", err)
	}
	if err := expectPriority(bidi, "u=6, i", 0); err != nil {
		return fmt.Errorf("bidi: %w", err)
	}
	bidi.SetPriority(1, false)
	if err := bidi.Send(&interoppb.EchoRequest{Message: "b"}); err != nil {
		return fmt.Errorf("bidi: send b: %w", err)
	}
	if err := expectPriority(bidi, "u=1", 1); err != nil {
		return fmt.Errorf("bidi: %w", err)
	}
	if err := bidi.CloseSend(); err != nil {
		return fmt.Errorf("bidi: close send: %w", err)
	}
	if err := expectEnd(bidi); err != nil {
		return fmt.Errorf("bidi: %w", err)
	}
	return nil
}

// expectPriority receives the next response of a priority-update call, which
// must carry the priority want at position index.
func expectPriority(stream echoStream, want string, index uint32) error {
	response, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("response %d: %w", index, err)
	}
	if err := expectResponse(response, want, index); err != nil {
		return fmt.Errorf("priority the server read: %w", err)
	}
	return nil
}

// runPriority is the priority scenario: the server reads back the priority
// each call carries, and none for a call without one.
func runPriority(ctx context.Context, env *scenarioEnv) error {
	calls := []struct {
		options []trevrpc.CallOption
		want    string
	}{
		{[]trevrpc.CallOption{trevrpc.WithPriority(6, true)}, "u=6, i"},
		{[]trevrpc.CallOption{trevrpc.WithPriority(1, false)}, "u=1"},
		{nil, "none"},
	}
	for _, call := range calls {
		var trailers trevrpc.Metadata
		options := append([]trevrpc.CallOption{
			trevrpc.WithMetadata("interop-priority", []byte("1")),
			trevrpc.CaptureResponseMetadata(&trailers),
		}, call.options...)
		response, err := env.echo.Unary(ctx, &interoppb.EchoRequest{Message: "p"}, options...)
		if err != nil {
			return err
		}
		if err := expectResponse(response, "p", 0); err != nil {
			return err
		}
		if err := expectMetadata("trailing metadata", trailers, "interop-priority", call.want); err != nil {
			return err
		}
	}
	return nil
}

// runTransport is the transport scenario: the server names the transport the
// call arrived over, which must be the one the channel reports.
func runTransport(ctx context.Context, env *scenarioEnv) error {
	var trailers trevrpc.Metadata
	response, err := env.echo.Unary(ctx, &interoppb.EchoRequest{Message: "t"},
		trevrpc.WithMetadata("interop-transport", []byte("1")),
		trevrpc.CaptureResponseMetadata(&trailers),
	)
	if err != nil {
		return err
	}
	if err := expectResponse(response, "t", 0); err != nil {
		return err
	}
	return expectMetadata("trailing metadata", trailers, "interop-transport", string(env.currentTransport()))
}

// runUnaryRetryDelay is the unary-retry-delay scenario: a ResourceExhausted
// failure that carries a google.rpc.RetryInfo, and one that does not.
func runUnaryRetryDelay(ctx context.Context, env *scenarioEnv) error {
	c := env.echo
	_, err := c.Unary(ctx, &interoppb.EchoRequest{FailCode: 8, FailMessage: "slow down"})
	if err := expectStatus(err, trevrpc.CodeResourceExhausted, "slow down"); err != nil {
		return err
	}
	if delay, ok := trevrpc.RetryDelay(err); !ok || delay != 1500*time.Millisecond {
		return fmt.Errorf("retry delay = %v, %v, want 1.5s", delay, ok)
	}
	_, err = c.Unary(ctx, &interoppb.EchoRequest{FailCode: 5, FailMessage: "missing"})
	if delay, ok := trevrpc.RetryDelay(err); ok {
		return fmt.Errorf("a NotFound failure has retry delay %v", delay)
	}
	return nil
}

// runValidation is the validation scenario: ValidatedEcho calls that keep and
// break its standard and CEL rules.
func runValidation(ctx context.Context, env *scenarioEnv) error {
	c := env.validated
	response, err := c.Unary(ctx, &interoppb.ValidatedRequest{Message: "hello"})
	if err != nil {
		return err
	}
	if err := expectResponse(response, "hello", 0); err != nil {
		return err
	}
	_, err = c.Unary(ctx, &interoppb.ValidatedRequest{Message: ""})
	if err := expectViolation("empty message", err, "string.min_len", "message"); err != nil {
		return err
	}
	_, err = c.Unary(ctx, &interoppb.ValidatedRequest{Message: "forbidden"})
	if err := expectViolation("forbidden message", err, "message.not_forbidden", ""); err != nil {
		return err
	}
	call, err := c.ClientStream(ctx)
	if err != nil {
		return err
	}
	defer closeQuietly(call)
	// The server may fail the call before the second message is sent; the
	// response reports it either way.
	if err := call.Send(&interoppb.ValidatedRequest{Message: "a"}); err == nil {
		_ = call.Send(&interoppb.ValidatedRequest{Message: ""})
	}
	_, err = call.CloseAndRecv()
	return expectViolation("streamed empty message", err, "string.min_len", "message")
}

// expectViolation checks that err is an InvalidArgument status whose
// buf.validate.Violations detail holds one violation of rule, on the field
// named field, or on the message itself when field is empty.
func expectViolation(what string, err error, rule, field string) error {
	if err == nil {
		return fmt.Errorf("%s: got success, want InvalidArgument", what)
	}
	status := trevrpc.StatusFromError(err)
	if status.Code != trevrpc.CodeInvalidArgument {
		return fmt.Errorf("%s: got status %s %q, want InvalidArgument", what, status.Code, status.Message)
	}
	violations := &validate.Violations{}
	found, err := status.FindDetail(violations)
	if err != nil {
		return fmt.Errorf("%s: buf.validate.Violations does not decode: %w", what, err)
	}
	if !found {
		return fmt.Errorf("%s: no buf.validate.Violations detail in %+v", what, status.Details)
	}
	if len(violations.GetViolations()) != 1 {
		return fmt.Errorf("%s: got %d violations, want 1: %v", what, len(violations.GetViolations()), violations)
	}
	violation := violations.GetViolations()[0]
	var path []string
	for _, element := range violation.GetField().GetElements() {
		path = append(path, element.GetFieldName())
	}
	if violation.GetRuleId() != rule || strings.Join(path, ".") != field {
		return fmt.Errorf("%s: got rule %q on field %q, want %q on %q", what, violation.GetRuleId(), strings.Join(path, "."), rule, field)
	}
	return nil
}

// runConnectionMetadata is the connection-metadata scenario, on a channel of
// its own.
func runConnectionMetadata(ctx context.Context, env *scenarioEnv) error {
	channel, err := env.dial(ctx, trevrpc.DialOptions{
		ConnectionMetadata: trevrpc.Metadata{"interop-suffix": []byte("!")},
	})
	if err != nil {
		return err
	}
	defer closeQuietly(channel)
	c := interoppb.NewEchoClient(channel)
	call := func(message, want string, options ...trevrpc.CallOption) error {
		response, err := c.Unary(ctx, &interoppb.EchoRequest{Message: message}, options...)
		if err != nil {
			return fmt.Errorf("%s: %w", message, err)
		}
		return expectResponse(response, want, 0)
	}
	for _, message := range []string{"a", "b", "c"} {
		if err := call(message, message+"!"); err != nil {
			return err
		}
	}
	if err := call("d", "d?", trevrpc.WithMetadata("interop-suffix", []byte("?"))); err != nil {
		return err
	}
	if err := channel.SetConnectionMetadata(trevrpc.Metadata{"interop-suffix": []byte("#")}); err != nil {
		return err
	}
	return call("e", "e#")
}

// plainRecord is the message of the plain.records compression golden vector:
// a JSON record that compresses without a dictionary.
const plainRecord = `{"service":"search","region":"us-east-1","status":200,"latency_ms":118,"path":"/v1/search","query":"wireless headphones","results":[{"id":"p-1001","title":"Wireless headphones","price":59.99},{"id":"p-1002","title":"Wireless earbuds","price":39.99},{"id":"p-1003","title":"Wireless headphones pro","price":129.99}]}`

// runCompressedPlain is the compressed-plain scenario: CompressedEcho.Plain
// twice with plainRecord twice over. The first call's answer lets the second
// compress its request without a dictionary.
func runCompressedPlain(ctx context.Context, env *scenarioEnv) error {
	text := strings.Repeat(plainRecord, 2)
	for call := range 2 {
		var trailers trevrpc.Metadata
		response, err := env.compressed.Plain(ctx, &interoppb.PlainMessage{Text: text}, trevrpc.CaptureResponseMetadata(&trailers))
		if err != nil {
			return fmt.Errorf("call %d: %w", call, err)
		}
		if response.GetText() != text {
			return fmt.Errorf("call %d: echoed %.32q, want %.32q", call, response.GetText(), text)
		}
		received := string(trailers[plainCompressedReceivedKey])
		if received != "0" && received != "1" {
			return fmt.Errorf("call %d: %s = %q, want 0 or 1", call, plainCompressedReceivedKey, received)
		}
		if call == 1 && received != "1" {
			return fmt.Errorf("call %d: %s = %q: the request did not arrive compressed without a dictionary", call, plainCompressedReceivedKey, received)
		}
	}
	return nil
}

// compressedMessage is the i-th message of the compressed scenario: like the
// documents the interop dictionary was trained on, so it compresses.
func compressedMessage(i int) string {
	return fmt.Sprintf(`{"service":"search","region":"us-east-1","status":404,"latency_ms":%d}`, 100+i)
}

// runCompressed echoes messages that compress, in a unary call and on a
// bidirectional stream. With a dictionary on both sides they travel as
// ZSTD_MESSAGE frames; without, as MESSAGE frames.
func runCompressed(ctx context.Context, env *scenarioEnv) error {
	for i := range 2 {
		response, err := env.echo.Unary(ctx, &interoppb.EchoRequest{Message: compressedMessage(i)})
		if err != nil {
			return err
		}
		if response.GetMessage() != compressedMessage(i) {
			return fmt.Errorf("unary %d echoed %q", i, response.GetMessage())
		}
	}
	stream, err := env.echo.Bidi(ctx)
	if err != nil {
		return err
	}
	defer closeQuietly(stream)
	for i := range compressedMessages {
		if err := stream.Send(&interoppb.EchoRequest{Message: compressedMessage(i)}); err != nil {
			return fmt.Errorf("send %d: %w", i, err)
		}
	}
	if err := stream.CloseSend(); err != nil {
		return err
	}
	for i := range compressedMessages {
		response, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("receive %d: %w", i, err)
		}
		if response.GetMessage() != compressedMessage(i) || response.GetIndex() != uint32(i) {
			return fmt.Errorf("response %d is (%q, %d)", i, response.GetMessage(), response.GetIndex())
		}
	}
	return expectEnd(stream)
}

// compressedMessages is how many messages the compressed scenario streams.
const compressedMessages = 3

// compressedStreamMessages is how many messages the compressed-stream scenario
// streams.
const compressedStreamMessages = 8

// fieldCompressed is how many of the compressed-stream bidi messages a server
// that implements field compression receives field-compressed: every one after
// the first, which goes before the server's answer.
const fieldCompressed = compressedStreamMessages - 1

// optimisticStreamCompressed is how many of the compressed-stream messages a
// server receives stream-compressed when the client compresses them
// optimistically: the third and every later one.
const optimisticStreamCompressed = compressedStreamMessages - 2

// runCompressedStream is the compressed-stream scenario: CompressedEcho.Bidi,
// waiting for each echo, then CompressedEcho.ClientStream, sending every
// message at once. The client stream-compresses optimistically, without
// waiting for the server's answer, and the server reports how many requests
// arrived stream-compressed.
func runCompressedStream(ctx context.Context, env *scenarioEnv) error {
	if err := runCompressedBidi(ctx, env, optimisticStreamCompressed, fieldCompressed); err != nil {
		return fmt.Errorf("bidi: %w", err)
	}
	if err := runCompressedClientStream(ctx, env.compressed.ClientStream, optimisticStreamCompressed); err != nil {
		return fmt.Errorf("client stream: %w", err)
	}
	return nil
}

// runRefusedStream is the refused-stream scenario: RefusingEcho.ClientStream,
// which the server refuses and the client replays, then compressed-stream's
// calls. The bidi call is not optimistic after the refusal and compresses
// once the server's answer arrives; that answer makes the client-stream call
// optimistic again.
func runRefusedStream(ctx context.Context, env *scenarioEnv) error {
	if err := runCompressedClientStream(ctx, env.refusing.ClientStream, 0); err != nil {
		return fmt.Errorf("refused client stream: %w", err)
	}
	if err := runCompressedBidi(ctx, env, 1, 0); err != nil {
		return fmt.Errorf("bidi: %w", err)
	}
	if err := runCompressedClientStream(ctx, env.compressed.ClientStream, optimisticStreamCompressed); err != nil {
		return fmt.Errorf("client stream: %w", err)
	}
	return nil
}

// runCompressedBidi echoes the compressed-stream messages one at a time, with
// response headers read before the first echo, and expects the server to have
// received at least minCompressed of them stream-compressed and, if it reports
// field-compressed ones, at least minFields of those. Stream compression leaves
// response headers to the handler, as on any method.
func runCompressedBidi(ctx context.Context, env *scenarioEnv, minCompressed, minFields int) error {
	stream, err := env.compressed.Bidi(ctx, trevrpc.WithMetadata(headerKey, []byte("h")))
	if err != nil {
		return err
	}
	defer closeQuietly(stream)
	for i := range compressedStreamMessages {
		if err := stream.Send(&interoppb.EchoRequest{Message: compressedMessage(i)}); err != nil {
			return fmt.Errorf("send %d: %w", i, err)
		}
		if i == 0 {
			headers, err := stream.Headers()
			if err != nil {
				return fmt.Errorf("headers: %w", err)
			}
			if err := expectMetadata("headers", headers, headerKey, "h"); err != nil {
				return err
			}
		}
		response, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("receive %d: %w", i, err)
		}
		if err := expectResponse(response, compressedMessage(i), uint32(i)); err != nil {
			return fmt.Errorf("response %d: %w", i, err)
		}
	}
	if err := stream.CloseSend(); err != nil {
		return err
	}
	if err := expectEnd(stream); err != nil {
		return err
	}
	status, ok := stream.TerminalStatus()
	if !ok {
		return errors.New("no terminal status after the end of the stream")
	}
	if value := string(status.Metadata[trailerKey]); value != "h" {
		return fmt.Errorf("trailing metadata %s = %q, want %q", trailerKey, value, "h")
	}
	if err := expectStreamCompressed(status.Metadata, minCompressed); err != nil {
		return err
	}
	return expectFieldCompressed(status.Metadata, minFields)
}

// runCompressedClientStream sends the compressed-stream messages at once on
// the client-streaming method start opens, and expects their concatenation
// echoed, each message received once. With minCompressed above zero, the
// server must have received at least that many stream-compressed.
func runCompressedClientStream(
	ctx context.Context,
	start func(context.Context, ...trevrpc.CallOption) (trevrpc.ClientStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse], error),
	minCompressed int,
) error {
	var trailers trevrpc.Metadata
	call, err := start(ctx, trevrpc.CaptureResponseMetadata(&trailers))
	if err != nil {
		return err
	}
	defer closeQuietly(call)
	var want strings.Builder
	for i := range compressedStreamMessages {
		if err := call.Send(&interoppb.EchoRequest{Message: compressedMessage(i)}); err != nil {
			return fmt.Errorf("send %d: %w", i, err)
		}
		want.WriteString(compressedMessage(i))
	}
	response, err := call.CloseAndRecv()
	if err != nil {
		return err
	}
	if err := expectResponse(response, want.String(), compressedStreamMessages); err != nil {
		return err
	}
	if minCompressed == 0 {
		return nil
	}
	return expectStreamCompressed(trailers, minCompressed)
}

// expectStreamCompressed checks that the server received at least
// minCompressed requests stream-compressed.
func expectStreamCompressed(trailers trevrpc.Metadata, minCompressed int) error {
	compressed, err := metadataCount(trailers, streamCompressedReceivedKey)
	if err != nil {
		return err
	}
	if compressed < minCompressed {
		return fmt.Errorf("%s = %d: expected at least %d requests to arrive stream-compressed", streamCompressedReceivedKey, compressed, minCompressed)
	}
	return nil
}

// expectFieldCompressed checks that a server that reports field-compressed
// requests, as one that implements field compression does, received at least
// minFields of them: more than zstd alone, which starts from the third message,
// could have compressed. Servers without the report are not checked.
func expectFieldCompressed(trailers trevrpc.Metadata, minFields int) error {
	if _, ok := trailers[fieldCompressedReceivedKey]; !ok {
		return nil
	}
	fields, err := metadataCount(trailers, fieldCompressedReceivedKey)
	if err != nil {
		return err
	}
	if fields < minFields {
		return fmt.Errorf("%s = %d: expected at least %d requests to arrive field-compressed", fieldCompressedReceivedKey, fields, minFields)
	}
	return nil
}

// Parameters of the unreliable scenario: the number of small requests, and
// the size of the large one, which cannot travel as a datagram.
const (
	unreliableRequests  = 50
	unreliableLargeSize = 4096
)

// incompressible returns n characters that zstd cannot shrink much: base64
// digits drawn by a fixed xorshift generator. A message of them stays too large
// for a datagram even when compression is on.
func incompressible(n int) string {
	const digits = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	state := uint64(0x9e3779b97f4a7c15)
	out := make([]byte, n)
	for i := range out {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		out[i] = digits[state%64]
	}
	return string(out)
}

// runUnreliable is the unreliable scenario of interop/README.md.
func runUnreliable(ctx context.Context, env *scenarioEnv) error {
	call, err := env.unreliable.Bidi(ctx)
	if err != nil {
		return err
	}
	defer closeQuietly(call)

	// Every message that was sent, and none was echoed yet.
	pending := make(map[string]bool)
	large := incompressible(unreliableLargeSize)
	messages := make([]string, 0, unreliableRequests+1)
	for i := range unreliableRequests {
		messages = append(messages, strconv.Itoa(i))
	}
	messages = append(messages, large)
	for _, message := range messages {
		pending[message] = true
	}
	send := func(message string) error {
		return call.Send(&interoppb.EchoRequest{Message: message, Count: 1})
	}
	responses := 0
	// recv takes the next response, and reports false at the end of the stream.
	recv := func() (bool, error) {
		response, err := call.Recv()
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("response %d: %w", responses, err)
		}
		if !pending[response.Message] || response.Index != 0 {
			return false, fmt.Errorf("unexpected or repeated response (%.32q, %d)", response.Message, response.Index)
		}
		delete(pending, response.Message)
		responses++
		return true, nil
	}

	for _, message := range messages[:unreliableRequests] {
		if err := send(message); err != nil {
			return err
		}
	}
	// The stream may overtake the datagrams still queued, and the server drops
	// those that arrive after the requests end: send the rest once one came back.
	if more, err := recv(); err != nil {
		return err
	} else if !more {
		return errors.New("the stream ended before the first response")
	}
	if err := send(large); err != nil {
		return err
	}
	if err := call.CloseSend(); err != nil {
		return err
	}
	for {
		more, err := recv()
		if err != nil {
			return err
		}
		if !more {
			break
		}
	}
	if pending[large] {
		return errors.New("the 4096-byte echo, which cannot be a datagram, is missing")
	}

	status, ok := call.TerminalStatus()
	if !ok {
		return errors.New("no terminal status after the end of the stream")
	}
	received, err := metadataCount(status.Metadata, receivedKey)
	if err != nil {
		return err
	}
	datagrams, err := metadataCount(status.Metadata, datagramsReceivedKey)
	if err != nil {
		return err
	}
	total := len(messages)
	if env.transport != trevrpc.TransportQUIC {
		if responses != total || received != total || datagrams != 0 {
			return fmt.Errorf("on %s: %d responses, %s = %d, %s = %d; want %d, %d, 0", env.transport, responses, receivedKey, received, datagramsReceivedKey, datagrams, total, total)
		}
		return nil
	}
	if received < 1 || received > total || datagrams < 1 {
		return fmt.Errorf("on QUIC: %s = %d, %s = %d; want 1..%d and at least 1", receivedKey, received, datagramsReceivedKey, datagrams, total)
	}
	if env.datagramFrames != nil && env.datagramFrames() == 0 {
		return errors.New("the connection received no DATAGRAM frames, so the server sent no response as a datagram")
	}
	return nil
}

// Parameters of the droppable scenario: the number of large requests sent
// without waiting, and their size.
const (
	droppableRequests = 20
	droppableSize     = 16384
)

// droppableResponse identifies a response of the droppable scenario.
type droppableResponse struct {
	message string
	index   uint32
}

// runDroppable is the droppable scenario of interop/README.md.
func runDroppable(ctx context.Context, env *scenarioEnv) error {
	return droppableScenario(ctx, env, false)
}

// runDroppableTagged is the droppable-tagged scenario of interop/README.md.
func runDroppableTagged(ctx context.Context, env *scenarioEnv) error {
	return droppableScenario(ctx, env, true)
}

// droppableScenario is the droppable scenario, or droppable-tagged when tagged
// is set: then the large requests are of group 1 and layer 1, a key of group 2
// follows them, and both supersedes spare the key.
func droppableScenario(ctx context.Context, env *scenarioEnv, tagged bool) error {
	call, err := env.droppable.Bidi(ctx)
	if err != nil {
		return err
	}
	defer closeQuietly(call)

	// Every response that can arrive, and none did yet.
	pending := map[droppableResponse]bool{{"first", 0}: true}
	large := make([]string, droppableRequests)
	for i := range large {
		// Distinct messages of the full size, so that a repeated response is
		// told from a repeated request.
		large[i] = fmt.Sprintf("%02d", i) + incompressible(droppableSize)[2:]
		pending[droppableResponse{large[i], 0}] = true
	}
	key := fmt.Sprintf("%02d", droppableRequests) + incompressible(droppableSize)[2:]
	if tagged {
		pending[droppableResponse{key, 0}] = true
		// Only on a transport without message streams, which checks below.
		pending[droppableResponse{"late", 0}] = true
	}
	for index := range uint32(3) {
		pending[droppableResponse{"last", index}] = true
	}
	responses := 0
	received := make(map[droppableResponse]bool)
	// recv takes the next response, and reports false at the end of the stream.
	recv := func() (bool, error) {
		response, err := call.Recv()
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("response %d: %w", responses, err)
		}
		key := droppableResponse{response.Message, response.Index}
		if !pending[key] || received[key] {
			return false, fmt.Errorf("unexpected or repeated response (%.32q, %d)", response.Message, response.Index)
		}
		received[key] = true
		responses++
		return true, nil
	}

	// The first response proves that the server accepted message streams, so
	// that the requests after it travel on them.
	if err := call.Send(&interoppb.EchoRequest{Message: "first", Count: 1}); err != nil {
		return err
	}
	if more, err := recv(); err != nil {
		return err
	} else if !more {
		return errors.New("the stream ended before the first response")
	}

	// Read the responses while the requests are sent, so that neither side
	// waits for the other on a transport with a single stream per call.
	done := make(chan error, 1)
	go func() {
		for {
			more, err := recv()
			if err != nil || !more {
				done <- err
				return
			}
		}
	}()
	sendErr := func() error {
		if !tagged {
			for _, message := range large {
				if err := call.Send(&interoppb.EchoRequest{Message: message, Count: 1}); err != nil {
					return err
				}
			}
			call.SupersedeRequests()
			if err := call.Send(&interoppb.EchoRequest{Message: "last", Count: 3, Supersede: true}); err != nil {
				return err
			}
			return call.CloseSend()
		}
		stale := trevrpc.MessageOptions{Group: 1, Layer: 1}
		for _, message := range large {
			if err := call.SendWithOptions(&interoppb.EchoRequest{Message: message, Count: 1, Group: 1, Layer: 1}, stale); err != nil {
				return err
			}
		}
		current := trevrpc.MessageOptions{Group: 2}
		// The key goes ahead of the call's other messages, with an urgency of
		// its own, and asks the server to send its response the same way.
		keyOptions := trevrpc.MessageOptions{Group: 2, Priority: trevrpc.MessageUrgency(0)}
		if err := call.SendWithOptions(&interoppb.EchoRequest{Message: key, Count: 1, Group: 2, Urgency: proto.Uint32(0)}, keyOptions); err != nil {
			return err
		}
		call.SupersedeRequests(trevrpc.BeforeGroup(2))
		// Sent after the supersede, but of a group below 2: the client drops it
		// where it would go on a message stream.
		if err := call.SendWithOptions(&interoppb.EchoRequest{Message: "late", Count: 1, Group: 1, Layer: 1}, stale); err != nil {
			return err
		}
		last := &interoppb.EchoRequest{Message: "last", Count: 3, Group: 2, Supersede: true, SupersedeFromLayer: 1}
		if err := call.SendWithOptions(last, current); err != nil {
			return err
		}
		return call.CloseSend()
	}()
	if sendErr != nil {
		// Let the receiver finish. A send fails once the call ended, whose
		// status the receiver reads, so report that when there is one.
		closeQuietly(call)
		if recvErr := <-done; recvErr != nil {
			return recvErr
		}
		return sendErr
	}
	if err := <-done; err != nil {
		return err
	}

	// The server sends these after the supersede that could drop the others.
	for _, key := range []droppableResponse{{"first", 0}, {"last", 0}, {"last", 1}, {"last", 2}} {
		if !received[key] {
			return fmt.Errorf("the response (%s, %d), which the server sends after the supersede, is missing", key.message, key.index)
		}
	}
	// Neither supersede selects the key.
	if tagged && !received[droppableResponse{key, 0}] {
		return errors.New("the key's response, which neither supersede selects, is missing")
	}

	status, ok := call.TerminalStatus()
	if !ok {
		return errors.New("no terminal status after the end of the stream")
	}
	requests, err := metadataCount(status.Metadata, receivedKey)
	if err != nil {
		return err
	}
	streams, err := metadataCount(status.Metadata, messageStreamsReceivedKey)
	if err != nil {
		return err
	}
	total := droppableRequests + 2
	least := 2
	if tagged {
		// The key, and the late request where it arrives.
		total += 2
		least++
		late := received[droppableResponse{"late", 0}]
		if reliable := env.transport != trevrpc.TransportQUIC; late != reliable {
			return fmt.Errorf("on %s: the late request's response arrived = %v, want %v: it is of a group superseded before it was sent", env.transport, late, reliable)
		}
	}
	if env.transport != trevrpc.TransportQUIC {
		if want := total + 2; responses != want || requests != total || streams != 0 {
			return fmt.Errorf("on %s: %d responses, %s = %d, %s = %d; want %d, %d, 0", env.transport, responses, receivedKey, requests, messageStreamsReceivedKey, streams, want, total)
		}
		return nil
	}
	if tagged {
		// The late request never leaves the client.
		total--
	}
	if requests < least || requests > total || streams < 1 {
		return fmt.Errorf("on QUIC: %s = %d, %s = %d; want %d..%d and at least 1", receivedKey, requests, messageStreamsReceivedKey, streams, least, total)
	}
	return nil
}

// metadataCount reads the decimal trailing metadata entry key.
func metadataCount(metadata trevrpc.Metadata, key string) (int, error) {
	value, ok := metadata[key]
	if !ok {
		return 0, fmt.Errorf("trailing metadata has no %s", key)
	}
	count, err := strconv.Atoi(string(value))
	if err != nil || count < 0 {
		return 0, fmt.Errorf("trailing metadata %s = %q, want a decimal count", key, value)
	}
	return count, nil
}

// expectMetadata checks that metadata holds exactly one entry, key = value.
func expectMetadata(what string, metadata trevrpc.Metadata, key, value string) error {
	if len(metadata) != 1 || string(metadata[key]) != value {
		return fmt.Errorf("%s = %v, want {%s: %q}", what, metadata, key, value)
	}
	return nil
}

func expectResponse(response *interoppb.EchoResponse, message string, index uint32) error {
	if response.Message != message || response.Index != index {
		return fmt.Errorf("got (%.32q, %d), want (%.32q, %d)", response.Message, response.Index, message, index)
	}
	return nil
}

func expectStatus(err error, code trevrpc.Code, message string) error {
	if err == nil {
		return fmt.Errorf("got success, want status %s %q", code, message)
	}
	status := trevrpc.StatusFromError(err)
	if status.Code != code || status.Message != message {
		return fmt.Errorf("got status %s %q, want %s %q", status.Code, status.Message, code, message)
	}
	return nil
}

// echoStream is the receive side shared by server-streaming and bidirectional calls.
type echoStream interface {
	Recv() (*interoppb.EchoResponse, error)
}

func expectEchoes(stream echoStream, message string, count uint32) error {
	for index := range count {
		response, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("response %d: %w", index, err)
		}
		if err := expectResponse(response, message, index); err != nil {
			return fmt.Errorf("response %d: %w", index, err)
		}
	}
	return nil
}

func expectEnd(stream echoStream) error {
	response, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("end of stream: %w", err)
	}
	return fmt.Errorf("unexpected extra response %q", response.Message)
}
