package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/qlog"
	"github.com/quic-go/quic-go/qlogwriter"

	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
	"trev.zip/llc/trevrpc/trevrpc-go/cmd/trevrpc-interop/interoppb"
	"trev.zip/llc/trevrpc/trevrpc-go/protovalidatetrevrpc"
)

// benchGrace is how long operations that are still running when the measured
// window ends get to finish before they are cancelled.
const benchGrace = scenarioTimeout

// benchErrorBackoff is how long a worker pauses after a failed operation, so a
// dead connection does not turn into a busy loop.
const benchErrorBackoff = time.Millisecond

// pacedDeadline is how long after its send a paced message's echo may arrive
// and still count as delivered. A later echo is too late for real-time
// traffic, so it counts as lost.
const pacedDeadline = 500 * time.Millisecond

// benchMaxPause is the longest --pause: a day, far longer than any window,
// and well inside what a time.Duration holds.
const benchMaxPause = 24 * time.Hour

const (
	// benchPadKey is the request metadata key of --metadata-size.
	benchPadKey = "bench-pad"
	// benchMaxMetadataSize is the largest value TrevRPC metadata allows.
	benchMaxMetadataSize = 8 * 1024
)

type benchConfig struct {
	connectionConfig
	scenario string
	size     int
	metadata int
	// metadataScope is where the bench-pad entry goes: "call" sends it with
	// every call, "connection" as connection metadata.
	metadataScope string
	concurrency   int
	// connections is how many channels the workers spread over.
	connections int
	messages    int
	rate        float64
	// pause is --pause: the seconds a burst-stream worker leaves its stream
	// idle between bursts.
	pause       float64
	duration    float64
	warmup      float64
	payload     string
	compression string
	dictionary  string
	// validation is which ValidationBench request type the validation
	// scenarios send: none, standard or cel.
	validation string
	// clientValidation is --client-validation: on makes the validation
	// scenarios' clients check every request against its rules before
	// sending it, off leaves that to the server.
	clientValidation string
	// slowUS is --slow-us: the latency in microseconds above which an operation
	// counts as slow, or 0 to not count.
	slowUS int
	// timelineMS is --timeline-ms: the width in milliseconds of the intervals
	// the delivered messages are counted in, or 0 to not count.
	timelineMS int
}

func (c *benchConfig) register(flags *flag.FlagSet) {
	c.connectionConfig.register(flags, "transport: quic or tcp (QMux over TLS)")
	flags.StringVar(&c.scenario, "scenario", "", "unary, server-stream, client-stream, bidi, unreliable-server-stream, unreliable-client-stream, paced, unreliable-paced, paced-bulk, paced-background, burst-stream, validation-unary, validation-client-stream, live, live-droppable, live-video, live-video-layers or live-video-urgent")
	flags.IntVar(&c.size, "size", 64, "length of EchoRequest.message in bytes")
	flags.IntVar(&c.metadata, "metadata-size", 0, "bytes of the bench-pad request metadata entry sent with every call; 0 sends none")
	flags.StringVar(&c.metadataScope, "metadata-scope", "call", "call (the bench-pad entry goes with every call) or connection (as connection metadata)")
	flags.IntVar(&c.connections, "connections", 1, "channels, each with its own connection, that the workers spread over in turn")
	flags.IntVar(&c.concurrency, "concurrency", 1, "workers, each with one call or stream in flight")
	flags.IntVar(&c.messages, "messages", 100, "messages per streaming call, or per burst of burst-stream")
	flags.Float64Var(&c.rate, "rate", 100, "messages per second each worker of a paced scenario sends, or frames per second a live scenario asks for")
	flags.Float64Var(&c.pause, "pause", 1, "seconds a burst-stream worker leaves its stream idle between bursts")
	flags.Float64Var(&c.duration, "duration", 5, "measured seconds")
	flags.Float64Var(&c.warmup, "warmup", 1, "seconds run before measuring")
	flags.StringVar(&c.payload, "payload", "repeat", "EchoRequest.message: repeat (x repeated) or records (a new log-records message per request)")
	flags.StringVar(&c.compression, "compression", "none", "none, dictionary, stream, stream-zstd or stream-dictionary")
	flags.StringVar(&c.dictionary, "dictionary", "", "zstd dictionary file for the dictionary and stream-dictionary compression modes")
	flags.StringVar(&c.validation, "validation", "none", "rules the validation scenarios' requests carry: none, standard or cel")
	flags.StringVar(&c.clientValidation, "client-validation", "off", "whether the validation scenarios' clients check each request against the rules of its type before sending it: off or on")
	flags.IntVar(&c.slowUS, "slow-us", 0, "count the operations, or paced messages, slower than this many microseconds as slow; 0 counts none")
	flags.IntVar(&c.timelineMS, "timeline-ms", 0, "count the messages delivered in each interval of this many milliseconds of the window; 0 counts none")
}

// benchCompressions are the --compression modes and the scenarios each runs.
// The stream modes call CompressedEcho, whose streaming methods allow stream
// compression and whose Unary allows compression without a dictionary.
var benchCompressions = map[string][]string{
	"none":              nil, // every scenario
	"dictionary":        {"unary", "client-stream", "bidi"},
	"stream":            {"unary", "client-stream", "bidi"},
	"stream-zstd":       {"unary", "client-stream", "bidi"},
	"stream-dictionary": {"unary", "client-stream", "bidi"},
}

// usesDictionary reports whether the compression mode needs --dictionary.
func (c *benchConfig) usesDictionary() bool {
	return c.compression == "dictionary" || c.compression == "stream-dictionary"
}

// streamCompressed reports whether the compression mode calls CompressedEcho.
func (c *benchConfig) streamCompressed() bool {
	return c.compression == "stream" || c.compression == "stream-zstd" || c.compression == "stream-dictionary"
}

func (c *benchConfig) validate() error {
	if err := c.check("bench", "quic", "tcp"); err != nil {
		return err
	}
	if _, ok := benchScenarios[c.scenario]; !ok {
		return fmt.Errorf("bench: unknown --scenario %q", c.scenario)
	}
	scenarios, ok := benchCompressions[c.compression]
	switch {
	case !ok:
		return fmt.Errorf("bench: unknown --compression %q", c.compression)
	case scenarios != nil && !slices.Contains(scenarios, c.scenario):
		return fmt.Errorf("bench: --compression %s does not run the %s scenario", c.compression, c.scenario)
	case c.usesDictionary() != (c.dictionary != ""):
		return fmt.Errorf("bench: --compression %s and --dictionary go together", c.compression)
	case c.payload != "repeat" && c.payload != "records":
		return fmt.Errorf("bench: unknown --payload %q", c.payload)
	case c.live() && c.payload != "repeat":
		return fmt.Errorf("bench: --payload %s does not run the %s scenario", c.payload, c.scenario)
	case c.metadataScope != "call" && c.metadataScope != "connection":
		return fmt.Errorf("bench: unknown --metadata-scope %q", c.metadataScope)
	}
	if _, ok := benchValidations[c.validation]; !ok {
		return fmt.Errorf("bench: unknown --validation %q", c.validation)
	}
	if c.validation != "none" && !c.validated() {
		return fmt.Errorf("bench: --validation %s runs the validation scenarios only", c.validation)
	}
	if c.clientValidation != "off" && c.clientValidation != "on" {
		return fmt.Errorf("bench: unknown --client-validation %q", c.clientValidation)
	}
	if c.clientValidation == "on" && !c.validated() {
		return errors.New("bench: --client-validation on runs the validation scenarios only")
	}
	switch {
	case c.size < 0:
		return errors.New("bench: --size must not be negative")
	case c.live() && c.size > liveMaxSize:
		return fmt.Errorf("bench: --size must be at most %d for the %s scenario", liveMaxSize, c.scenario)
	case c.video() && c.size*liveKeyframeScale > liveMaxSize:
		return fmt.Errorf("bench: --size must be at most %d for the %s scenario, whose keyframes are %d times as large", liveMaxSize/liveKeyframeScale, c.scenario, liveKeyframeScale)
	case c.live() && !(c.rate >= liveMinRate && c.rate <= liveMaxRate):
		return fmt.Errorf("bench: --rate must be between %g and %g for the %s scenario", liveMinRate, liveMaxRate, c.scenario)
	case c.metadata < 0 || c.metadata > benchMaxMetadataSize:
		return fmt.Errorf("bench: --metadata-size must be between 0 and %d", benchMaxMetadataSize)
	case c.concurrency < 1:
		return errors.New("bench: --concurrency must be at least 1")
	case c.connections < 1 || c.connections > c.concurrency:
		return errors.New("bench: --connections must be between 1 and --concurrency")
	case c.messages < 1 || uint64(c.messages) > math.MaxUint32:
		return errors.New("bench: --messages must be between 1 and 2^32-1")
	case !(c.rate > 0) || time.Duration(float64(time.Second)/c.rate) < 1:
		return errors.New("bench: --rate must be positive and at most 10^9")
	case !(c.pause >= 0) || c.pause > benchMaxPause.Seconds():
		return fmt.Errorf("bench: --pause must be between 0 and %g", benchMaxPause.Seconds())
	case !(c.duration > 0):
		return errors.New("bench: --duration must be positive")
	case !(c.warmup >= 0):
		return errors.New("bench: --warmup must not be negative")
	case c.slowUS < 0:
		return errors.New("bench: --slow-us must not be negative")
	case c.timelineMS < 0:
		return errors.New("bench: --timeline-ms must not be negative")
	}
	return nil
}

// paced reports whether the scenario sends at --rate.
func (c *benchConfig) paced() bool {
	switch c.scenario {
	case "paced", "unreliable-paced", "paced-bulk", "paced-background":
		return true
	}
	return false
}

// bulkOptions returns the options of the bulk call that runs on every channel
// next to the paced workers, and false for a scenario without one: paced-bulk
// leaves the call at the default priority, which the paced calls have too,
// and paced-background makes it urgency 7, incremental.
func (c *benchConfig) bulkOptions() ([]trevrpc.CallOption, bool) {
	switch c.scenario {
	case "paced-bulk":
		return c.callOptions(), true
	case "paced-background":
		return append(c.callOptions(), trevrpc.WithPriority(7, true)), true
	}
	return nil, false
}

// burst reports whether the scenario sends bursts separated by pauses.
func (c *benchConfig) burst() bool { return c.scenario == "burst-stream" }

// requestValidator returns the validator the channels check requests with
// before sending them, or nil when --client-validation is off, so that the
// calls pay nothing for it.
func (c *benchConfig) requestValidator() trevrpc.Validator {
	if c.clientValidation != "on" {
		return nil
	}
	return protovalidatetrevrpc.New(nil)
}

// validated reports whether the scenario calls ValidationBench.
func (c *benchConfig) validated() bool {
	return c.scenario == "validation-unary" || c.scenario == "validation-client-stream"
}

// interval is the time between the messages of a paced worker.
func (c *benchConfig) interval() time.Duration {
	return time.Duration(float64(time.Second) / c.rate)
}

// padMetadata returns the bench-pad request metadata entry, if --metadata-size
// asks for one.
func (c *benchConfig) padMetadata() trevrpc.Metadata {
	if c.metadata == 0 {
		return nil
	}
	return trevrpc.Metadata{benchPadKey: bytes.Repeat([]byte{'x'}, c.metadata)}
}

// callOptions returns the options every call carries: the bench-pad entry,
// unless it is connection metadata.
func (c *benchConfig) callOptions() []trevrpc.CallOption {
	if c.metadata == 0 || c.metadataScope == "connection" {
		return nil
	}
	return []trevrpc.CallOption{trevrpc.WithMetadata(benchPadKey, bytes.Repeat([]byte{'x'}, c.metadata))}
}

// benchWorkload is what one worker runs from the start of the warmup to the
// end of the measured window, recording what it measured in w.
type benchWorkload interface {
	work(ctx context.Context, w *benchWorker, start, end time.Time)
}

// benchOperation is one worker's unit of work. A worker runs its operations
// one after another and never concurrently.
type benchOperation interface {
	// run performs one operation and returns the application messages it
	// carried, noting in moments when each moved if it carried them one by
	// one. The context bounds the operation; a stream it opens lives as long
	// as the operation's owner.
	run(ctx context.Context, moments *benchMoments) (messages int, err error)
	// close releases whatever the operation holds across runs.
	close()
}

// benchMoments notes when each message of a worker's running operation moved:
// a stream's response when it was received, a request when its send returned.
// An operation that carries one message, or learns how many it delivered only
// when it ends, notes none, and its messages move when it finishes. Only the
// worker's goroutine uses it, and its times are reused from one operation to
// the next.
type benchMoments struct {
	delivered *atomic.Uint64
	now       func() time.Time
	times     []time.Time
}

// newBenchMoments returns the moments of w's operations, timed by now.
func newBenchMoments(w *benchWorker, now func() time.Time) *benchMoments {
	return &benchMoments{delivered: &w.delivered, now: now}
}

// moved notes that a message moved now.
func (m *benchMoments) moved() {
	// Delivered before the time is read, so that a message that moves in the
	// window is delivered before the end sample.
	m.delivered.Add(1)
	m.times = append(m.times, m.now())
}

// lossyOperation is implemented by the operations whose messages may be lost.
type lossyOperation interface {
	// lost returns how many messages the last successful run sent but did not
	// deliver. Loss is not an error.
	lost() int
}

// benchClients are the clients of the services the scenarios call.
type benchClients struct {
	// channel is the connection the clients share, on which the validation
	// scenarios call ValidationBench by method path.
	channel    trevrpc.Transport
	echo       *interoppb.EchoClient
	unreliable *interoppb.UnreliableEchoClient
	compressed *interoppb.CompressedEchoClient
	live       *interoppb.LiveBenchClient
}

// The calls of Echo and CompressedEcho, which have the same messages, and of
// ValidationBench, whose request types have the same encoding.
type (
	unaryCall[Req trevrpc.ProtoMessage]        func(context.Context, Req, ...trevrpc.CallOption) (*interoppb.EchoResponse, error)
	openClientStream[Req trevrpc.ProtoMessage] func(context.Context, ...trevrpc.CallOption) (trevrpc.ClientStreamingCall[Req, *interoppb.EchoResponse], error)
	openBidi                                   func(context.Context, ...trevrpc.CallOption) (trevrpc.BidirectionalStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse], error)
)

// unary returns the Unary call the compression mode uses.
func (c benchClients) unary(config benchConfig) unaryCall[*interoppb.EchoRequest] {
	if config.streamCompressed() {
		return c.compressed.Unary
	}
	return c.echo.Unary
}

// clientStream returns the ClientStream call the compression mode uses.
func (c benchClients) clientStream(config benchConfig) openClientStream[*interoppb.EchoRequest] {
	if config.streamCompressed() {
		return c.compressed.ClientStream
	}
	return c.echo.ClientStream
}

func newEchoResponse() *interoppb.EchoResponse { return &interoppb.EchoResponse{} }

func newEchoRequest(message string) *interoppb.EchoRequest {
	return &interoppb.EchoRequest{Message: message}
}

// bidi returns the Bidi call the compression mode uses.
func (c benchClients) bidi(config benchConfig) openBidi {
	if config.streamCompressed() {
		return c.compressed.Bidi
	}
	return c.echo.Bidi
}

// benchScenarios builds the operation of one worker for each scenario of
// bench/README.md. payload supplies the worker's request messages, all of
// --size bytes.
var benchScenarios = map[string]func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload{
	"unary": func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
		return operationLoop{operation: &unaryOperation[*interoppb.EchoRequest]{call: clients.unary(config), request: newEchoRequest, options: config.callOptions(), payload: payload}}
	},
	"server-stream": func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
		return operationLoop{operation: &serverStreamOperation{client: clients.echo, options: config.callOptions(), payload: payload, count: config.messages}}
	},
	"client-stream": func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
		return operationLoop{operation: &clientStreamOperation[*interoppb.EchoRequest]{open: clients.clientStream(config), request: newEchoRequest, options: config.callOptions(), payload: payload, count: config.messages}}
	},
	"bidi": func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
		return operationLoop{operation: &bidiOperation{open: clients.bidi(config), options: config.callOptions(), payload: payload}}
	},
	"unreliable-server-stream": func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
		return operationLoop{operation: &unreliableServerStreamOperation{client: clients.unreliable, options: config.callOptions(), message: payload.next(), count: config.messages}}
	},
	"unreliable-client-stream": func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
		return operationLoop{operation: &unreliableClientStreamOperation{client: clients.unreliable, options: config.callOptions(), message: payload.next(), count: config.messages}}
	},
	"paced": func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
		return &pacedWorkload{open: clients.echo.Bidi, options: config.callOptions(), payload: payload, interval: config.interval()}
	},
	"unreliable-paced": func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
		return &pacedWorkload{open: clients.unreliable.Bidi, options: config.callOptions(), payload: payload, interval: config.interval()}
	},
	"paced-bulk": func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
		return &pacedWorkload{open: clients.echo.Bidi, options: config.callOptions(), payload: payload, interval: config.interval()}
	},
	"paced-background": func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
		return &pacedWorkload{open: clients.echo.Bidi, options: config.callOptions(), payload: payload, interval: config.interval()}
	},
	"burst-stream": func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
		return &burstWorkload{open: clients.echo.Bidi, options: config.callOptions(), payload: payload, count: config.messages, pause: time.Duration(config.pause * float64(time.Second))}
	},
	"validation-unary": func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
		return operationLoop{operation: benchValidations[config.validation].unaryOperation(clients, config, payload)}
	},
	"validation-client-stream": func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
		return operationLoop{operation: benchValidations[config.validation].clientStreamOperation(clients, config, payload)}
	},
	"live": func(clients benchClients, config benchConfig, _ benchPayload) benchWorkload {
		return &liveWorkload{open: openLive(clients.live.Frames), options: config.callOptions(), request: config.liveRequest(), grace: liveGrace}
	},
	"live-droppable": func(clients benchClients, config benchConfig, _ benchPayload) benchWorkload {
		return &liveWorkload{open: openLive(clients.live.DroppableFrames), options: config.callOptions(), request: config.liveRequest(), grace: liveGrace}
	},
	"live-video":        liveVideoWorkload,
	"live-video-layers": liveVideoWorkload,
	"live-video-urgent": liveVideoWorkload,
}

// unaryOperation makes one unary call with a request that request builds
// around the next message.
type unaryOperation[Req trevrpc.ProtoMessage] struct {
	call    unaryCall[Req]
	request func(message string) Req
	options []trevrpc.CallOption
	payload benchPayload
}

func (o *unaryOperation[Req]) run(ctx context.Context, _ *benchMoments) (int, error) {
	message := o.payload.next()
	response, err := o.call(ctx, o.request(message), o.options...)
	if err != nil {
		return 0, err
	}
	if len(response.Message) != len(message) {
		return 0, fmt.Errorf("response has %d bytes, want %d", len(response.Message), len(message))
	}
	return 1, nil
}

func (*unaryOperation[Req]) close() {}

type serverStreamOperation struct {
	client  *interoppb.EchoClient
	options []trevrpc.CallOption
	payload benchPayload
	count   int
}

func (o *serverStreamOperation) run(ctx context.Context, moments *benchMoments) (int, error) {
	message := o.payload.next()
	stream, err := o.client.ServerStream(ctx, &interoppb.EchoRequest{Message: message, Count: uint32(o.count)}, o.options...)
	if err != nil {
		return 0, err
	}
	defer closeQuietly(stream)
	received := 0
	for {
		response, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return 0, err
		}
		if len(response.Message) != len(message) {
			return 0, fmt.Errorf("response has %d bytes, want %d", len(response.Message), len(message))
		}
		received++
		moments.moved()
	}
	if received != o.count {
		return 0, fmt.Errorf("received %d responses, want %d", received, o.count)
	}
	return received, nil
}

func (*serverStreamOperation) close() {}

// clientStreamOperation sends count requests that request builds around the
// next messages on one client stream.
type clientStreamOperation[Req trevrpc.ProtoMessage] struct {
	open    openClientStream[Req]
	request func(message string) Req
	options []trevrpc.CallOption
	payload benchPayload
	count   int
}

func (o *clientStreamOperation[Req]) run(ctx context.Context, moments *benchMoments) (int, error) {
	call, err := o.open(ctx, o.options...)
	if err != nil {
		return 0, err
	}
	defer closeQuietly(call)
	sent := 0
	for range o.count {
		message := o.payload.next()
		sent += len(message)
		if err := call.Send(o.request(message)); err != nil {
			return 0, err
		}
		moments.moved()
	}
	response, err := call.CloseAndRecv()
	if err != nil {
		return 0, err
	}
	if int(response.Index) != o.count || len(response.Message) != sent {
		return 0, fmt.Errorf("response covers %d messages and %d bytes, want %d and %d",
			response.Index, len(response.Message), o.count, sent)
	}
	return o.count, nil
}

func (*clientStreamOperation[Req]) close() {}

// unreliableServerStreamOperation sends one request that asks for count
// responses on an UnreliableEcho.Bidi stream and reads the responses that
// arrive until the status. The responses may travel as datagrams, and the
// ones that do not arrive are lost.
type unreliableServerStreamOperation struct {
	client  *interoppb.UnreliableEchoClient
	options []trevrpc.CallOption
	message string
	count   int
	missing int
}

func (o *unreliableServerStreamOperation) run(ctx context.Context, moments *benchMoments) (int, error) {
	call, err := o.client.Bidi(ctx, o.options...)
	if err != nil {
		return 0, err
	}
	defer closeQuietly(call)
	if err := call.Send(&interoppb.EchoRequest{Message: o.message, Count: uint32(o.count)}); err != nil {
		return 0, err
	}
	if err := call.CloseSend(); err != nil {
		return 0, err
	}
	received := 0
	for {
		response, err := call.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return 0, err
		}
		if len(response.Message) != len(o.message) {
			return 0, fmt.Errorf("response has %d bytes, want %d", len(response.Message), len(o.message))
		}
		received++
		moments.moved()
	}
	if received > o.count {
		return 0, fmt.Errorf("received %d responses, want at most %d", received, o.count)
	}
	o.missing = o.count - received
	return received, nil
}

func (o *unreliableServerStreamOperation) lost() int { return o.missing }

func (*unreliableServerStreamOperation) close() {}

// unreliableClientStreamOperation sends count requests that ask for no
// response on an UnreliableEcho.Bidi stream, and reads from the status how
// many of them the server received. The requests may travel as datagrams, and
// the ones that do not arrive are lost.
type unreliableClientStreamOperation struct {
	client  *interoppb.UnreliableEchoClient
	options []trevrpc.CallOption
	message string
	count   int
	missing int
}

func (o *unreliableClientStreamOperation) run(ctx context.Context, _ *benchMoments) (int, error) {
	call, err := o.client.Bidi(ctx, o.options...)
	if err != nil {
		return 0, err
	}
	defer closeQuietly(call)
	request := &interoppb.EchoRequest{Message: o.message}
	for range o.count {
		if err := call.Send(request); err != nil {
			return 0, err
		}
	}
	if err := call.CloseSend(); err != nil {
		return 0, err
	}
	if err := expectEnd(call); err != nil {
		return 0, err
	}
	status, ok := call.TerminalStatus()
	if !ok {
		return 0, errors.New("no terminal status after the end of the stream")
	}
	received, err := metadataCount(status.Metadata, receivedKey)
	if err != nil {
		return 0, err
	}
	if received > o.count {
		return 0, fmt.Errorf("server received %d requests, want at most %d", received, o.count)
	}
	o.missing = o.count - received
	return received, nil
}

func (o *unreliableClientStreamOperation) lost() int { return o.missing }

func (*unreliableClientStreamOperation) close() {}

// pacedWorkload keeps one Bidi stream open and sends a request that asks for
// one echo every interval, as real-time traffic does, while it reads the
// echoes as they arrive: on Echo.Bidi for paced, and on UnreliableEcho.Bidi,
// whose requests and echoes may travel as datagrams, for unreliable-paced.
// Each message scheduled inside the measured window is one operation:
// delivered, with the time from its send to its echo, if the echo arrives
// within pacedDeadline of the send, and lost otherwise. Every echo that
// arrives in time, in the window or not, counts in w.delivered as it arrives.
type pacedWorkload struct {
	open     openBidi
	options  []trevrpc.CallOption
	payload  benchPayload
	interval time.Duration
}

func (p *pacedWorkload) work(ctx context.Context, w *benchWorker, start, end time.Time) {
	base := time.Now()
	// Sending goes on past the window, so the echoes of its last messages
	// arrive under the same load.
	total := int(end.Add(pacedDeadline).Sub(base)/p.interval) + 1
	schedule := pacedSchedule{base: base, sent: make([]atomic.Int64, total), rtts: make([]time.Duration, total), delivered: &w.delivered, timeline: w.timeline, sampler: w.sampler}
	for i := range schedule.rtts {
		schedule.rtts[i] = -1
	}
	for next := 0; next < total; {
		var err error
		next, err = p.stream(ctx, &schedule, next)
		if err == nil {
			break
		}
		if now := time.Now(); !now.Before(start) && !now.After(end) {
			w.errors++
		}
		if sleepUntil(ctx, time.Now().Add(benchErrorBackoff)) != nil {
			break
		}
		// The messages whose time passed while the stream was down are lost,
		// not sent late.
		next = max(next, int(time.Since(base)/p.interval)+1)
	}
	for i, rtt := range schedule.rtts {
		scheduled := base.Add(time.Duration(i) * p.interval)
		if scheduled.Before(start) || !scheduled.Before(end) {
			continue
		}
		if inTime(rtt) {
			w.record(rtt)
			w.messages++
		} else {
			w.lost++
		}
	}
}

// bulkMessageSize and bulkMessages shape the bulk call of paced-bulk and
// paced-background: a server stream of 16 KiB responses, more than any run
// receives, so that the server always has response data queued.
const (
	bulkMessageSize = 16 << 10
	bulkMessages    = 1 << 20
)

// runBulk keeps one bulk call running on client until ctx ends, reading its
// responses as fast as they arrive, and opens another whenever one ends. It
// adds each response to received, which the result reports as bulk_msgs so
// that a run whose bulk call never moved fails instead of passing for paced.
func runBulk(ctx context.Context, client *interoppb.EchoClient, options []trevrpc.CallOption, received *atomic.Uint64) {
	request := &interoppb.EchoRequest{Message: strings.Repeat("b", bulkMessageSize), Count: bulkMessages}
	for ctx.Err() == nil {
		stream, err := client.ServerStream(ctx, request, options...)
		if err != nil {
			_ = sleepUntil(ctx, time.Now().Add(benchErrorBackoff))
			continue
		}
		for err == nil {
			if _, err = stream.Recv(); err == nil {
				received.Add(1)
			}
		}
		closeQuietly(stream)
		if !errors.Is(err, io.EOF) {
			_ = sleepUntil(ctx, time.Now().Add(benchErrorBackoff))
		}
	}
}

// pacedSchedule is what a paced worker knows of its messages,
// one scheduled every interval from base.
type pacedSchedule struct {
	base time.Time
	// sent[i] is when message i was sent, as nanoseconds after base plus one,
	// or 0 if it has not been. The sender writes it and the receiver reads it.
	sent []atomic.Int64
	// rtts[i] is how long after its send message i was echoed, or -1 if it
	// has not been. Only the receiver writes it.
	rtts []time.Duration
	// delivered counts the echoes that arrived in time, as they arrive, for
	// sampler to read at the same instants as the wire bytes.
	delivered *atomic.Uint64
	// timeline counts the echoes that arrived in time by the instant of their
	// arrival, or is nil.
	timeline *benchTimeline
	// sampler is told when the sender is about to send a message, or nil.
	sampler *wireSampler
}

// inTime reports whether a message echoed rtt after its send was delivered:
// echoed at all, and within pacedDeadline.
func inTime(rtt time.Duration) bool {
	return rtt >= 0 && rtt <= pacedDeadline
}

// stream opens a stream and sends messages next to the end of the schedule,
// each at its time, recording their echoes. It returns the first message it
// did not send.
func (p *pacedWorkload) stream(ctx context.Context, schedule *pacedSchedule, next int) (int, error) {
	call, err := p.open(ctx, p.options...)
	if err != nil {
		return next, err
	}
	received := make(chan error, 1)
	go func() { received <- receivePaced(call, schedule) }()
	for ; next < len(schedule.sent) && err == nil; next++ {
		if err = sleepUntil(ctx, schedule.base.Add(time.Duration(next)*p.interval)); err == nil {
			request := &interoppb.EchoRequest{Message: pacedMessage(next, p.payload.next()), Count: 1}
			// A sender that wakes behind its schedule after the window, as
			// after a stall, sends its overdue messages after the end sample:
			// their bytes are not in it, as their echoes will not be.
			schedule.sampler.observe(time.Now())
			schedule.sent[next].Store(int64(time.Since(schedule.base)) + 1)
			err = call.Send(request)
		}
	}
	if err == nil {
		err = call.CloseSend()
	}
	if err != nil {
		// Closing the call ends the receiver's Recv.
		closeQuietly(call)
		_ = <-received
		return next, err
	}
	err = <-received
	closeQuietly(call)
	return next, err
}

// receivePaced reads echoes until the status, recording how long after its
// send each arrived.
func receivePaced(call trevrpc.BidirectionalStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse], schedule *pacedSchedule) error {
	for {
		response, err := call.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		now := time.Now()
		arrived := int64(now.Sub(schedule.base)) + 1
		sequence, ok := pacedSequence(response.Message)
		if !ok || sequence >= len(schedule.sent) {
			return fmt.Errorf("echo %.20q carries no message number", response.Message)
		}
		sent := schedule.sent[sequence].Load()
		if sent == 0 {
			return fmt.Errorf("echo of message %d, which was not sent", sequence)
		}
		if schedule.rtts[sequence] < 0 {
			rtt := time.Duration(arrived - sent)
			schedule.rtts[sequence] = rtt
			if inTime(rtt) {
				schedule.delivered.Add(1)
				schedule.timeline.add(now, 1)
			}
		}
	}
}

// pacedMessage is the request message of paced message number
// sequence: the number in decimal and a space in place of the start of
// payload.
func pacedMessage(sequence int, payload string) string {
	prefix := strconv.Itoa(sequence) + " "
	if len(payload) <= len(prefix) {
		return prefix
	}
	return prefix + payload[len(prefix):]
}

// pacedSequence returns the message number a paced echo carries.
func pacedSequence(message string) (int, bool) {
	digits, _, ok := strings.Cut(message, " ")
	if !ok {
		return 0, false
	}
	sequence, err := strconv.Atoi(digits)
	return sequence, err == nil && sequence >= 0
}

// burstWorkload keeps one Echo.Bidi stream open and asks for a burst of count
// echoes with one request, {message, count}, reads them, then leaves the
// stream idle for pause before the next request, as a watch or a feed that
// delivers a batch of changes after a quiet spell does. Each burst is one
// operation, from its request to its last echo, counted when it finishes
// inside the window; its echoes count in msgs when they arrive there, and
// each has a latency from the request to its arrival. Only the time in
// bursts counts towards msgs_per_sec: the part of each successful burst
// inside the window adds to the worker's busy time. A failed burst counts
// one error, and the worker opens a new stream.
type burstWorkload struct {
	open    openBidi
	options []trevrpc.CallOption
	payload benchPayload
	count   int
	pause   time.Duration
	// now reads the time and sleep waits until an instant, or are nil for
	// time.Now and sleepUntil.
	now   func() time.Time
	sleep func(ctx context.Context, until time.Time) error
}

func (b *burstWorkload) work(ctx context.Context, w *benchWorker, start, end time.Time) {
	now, sleep := b.now, b.sleep
	if now == nil {
		now = time.Now
	}
	if sleep == nil {
		sleep = sleepUntil
	}
	moments := newBenchMoments(w, now)
	var call trevrpc.BidirectionalStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse]
	defer func() { closeBurstCall(call) }()
	// sent counts the requests on the current stream, which numbers the index
	// of their echoes.
	var sent uint32
	for first := true; ; first = false {
		// A pause that would outlast the window ends with it.
		if wake := now().Add(b.pause); !first && sleep(ctx, minTime(wake, end)) != nil {
			return
		}
		if call == nil {
			var err error
			if call, err = b.open(ctx, b.options...); err != nil {
				call = nil
				if at := now(); !at.Before(start) && at.Before(end) {
					w.errors++
				}
				if !now().Before(end) || sleep(ctx, now().Add(benchErrorBackoff)) != nil {
					return
				}
				continue
			}
			sent = 0
		}
		began := now()
		w.sampler.observe(began)
		if !began.Before(end) {
			return
		}
		moments.times = moments.times[:0]
		err := b.burst(call, sent, moments)
		sent++
		finished := now()
		inWindow := !finished.Before(start) && finished.Before(end)
		if err != nil {
			closeBurstCall(call)
			call = nil
			if inWindow {
				w.errors++
			}
			if sleep(ctx, now().Add(benchErrorBackoff)) != nil {
				return
			}
			continue
		}
		w.count(moments.times, start, end)
		w.busy += overlap(began, finished, start, end)
		if inWindow {
			w.operations++
			for _, at := range moments.times {
				w.record(at.Sub(began))
			}
		}
	}
}

// burst sends the request of burst number index on call and reads its count
// echoes, noting when each arrived.
func (b *burstWorkload) burst(call trevrpc.BidirectionalStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse], index uint32, moments *benchMoments) error {
	message := b.payload.next()
	if err := call.Send(&interoppb.EchoRequest{Message: message, Count: uint32(b.count)}); err != nil {
		return err
	}
	for range b.count {
		response, err := call.Recv()
		if errors.Is(err, io.EOF) {
			return errors.New("the stream ended inside a burst")
		}
		if err != nil {
			return err
		}
		if len(response.Message) != len(message) || response.Index != index {
			return fmt.Errorf("echo of request %d has %d bytes, want request %d and %d bytes",
				response.Index, len(response.Message), index, len(message))
		}
		moments.moved()
	}
	return nil
}

// closeBurstCall ends a burst-stream worker's stream, if it has one.
func closeBurstCall(call trevrpc.BidirectionalStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse]) {
	if call == nil {
		return
	}
	_ = call.CloseSend()
	closeQuietly(call)
}

// minTime returns the earlier of two instants.
func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// overlap returns how much of [from, to) lies inside [start, end).
func overlap(from, to, start, end time.Time) time.Duration {
	if from.Before(start) {
		from = start
	}
	if to.After(end) {
		to = end
	}
	return max(to.Sub(from), 0)
}

// bidiOperation keeps one Bidi stream open across operations, opening it again
// after a failure.
type bidiOperation struct {
	open    openBidi
	options []trevrpc.CallOption
	payload benchPayload
	call    trevrpc.BidirectionalStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse]
}

func (o *bidiOperation) run(ctx context.Context, _ *benchMoments) (int, error) {
	if o.call == nil {
		call, err := o.open(ctx, o.options...)
		if err != nil {
			return 0, err
		}
		o.call = call
	}
	if err := o.roundTrip(); err != nil {
		o.close()
		return 0, err
	}
	return 1, nil
}

func (o *bidiOperation) roundTrip() error {
	message := o.payload.next()
	if err := o.call.Send(&interoppb.EchoRequest{Message: message}); err != nil {
		return err
	}
	response, err := o.call.Recv()
	if err != nil {
		return err
	}
	if len(response.Message) != len(message) {
		return fmt.Errorf("response has %d bytes, want %d", len(response.Message), len(message))
	}
	return nil
}

func (o *bidiOperation) close() {
	if o.call == nil {
		return
	}
	_ = o.call.CloseSend()
	closeQuietly(o.call)
	o.call = nil
}

// benchWorker holds what one worker measured. Only its goroutine writes it,
// and only delivered, which is atomic, is read while the worker runs.
type benchWorker struct {
	latencies []time.Duration
	// keyframes are the latencies of a video scenario's keyframes: from when
	// each was due to when it arrived, or for one that never arrived to the
	// end of its call (see liveKeyframes).
	keyframes []time.Duration
	// keyframesLost counts the keyframes that never arrived.
	keyframesLost uint64
	messages      uint64
	lost          uint64
	errors        uint64
	// slowAfter is the latency above which a measured operation counts in
	// slow, or 0 to count none.
	slowAfter time.Duration
	slow      uint64
	// timeline counts the messages the worker delivered in each interval of the
	// window, or is nil. An operation loop's goroutine writes it; a paced
	// worker's stream receivers do, one stream at a time.
	timeline *benchTimeline
	// delivered counts the messages that moved, or the paced echoes that
	// arrived in time, in the window or not, for sampler to read at the same
	// instants as the wire bytes. A message counts once it has moved, by when
	// its bytes have, whether or not its operation then succeeds.
	delivered atomic.Uint64
	// sampler is told when the worker starts an operation or sends a paced
	// message, or nil.
	sampler *wireSampler
	// operations counts the bursts of burst-stream that finished inside the
	// window, whose latencies are one per echo, and busy is the time its
	// successful bursts spent inside the window.
	operations uint64
	busy       time.Duration
}

// count counts the messages that moved at times inside [start, end).
func (w *benchWorker) count(times []time.Time, start, end time.Time) {
	for _, at := range times {
		if !at.Before(start) && at.Before(end) {
			w.messages++
			w.timeline.add(at, 1)
		}
	}
}

// record keeps the latency of a measured operation or paced message.
func (w *benchWorker) record(latency time.Duration) {
	w.latencies = append(w.latencies, latency)
	if w.slowAfter > 0 && latency > w.slowAfter {
		w.slow++
	}
}

// benchTimeline counts messages in the consecutive intervals, buckets, of the
// measured window [start, end). One goroutine at a time writes it, so each
// worker has its own, which summarize adds up. A nil timeline counts nothing.
type benchTimeline struct {
	start, end time.Time
	bucket     time.Duration
	msgs       []uint64
}

// newBenchTimeline returns a timeline with ceil(window / bucket) buckets. The
// window is rounded to a microsecond first, so that --duration 0.3, which
// converts to a few nanoseconds more or less than 300 ms, does not gain or
// lose a bucket against --timeline-ms 100.
func newBenchTimeline(start, end time.Time, bucket time.Duration) *benchTimeline {
	buckets := int((end.Sub(start).Round(time.Microsecond) + bucket - 1) / bucket)
	return &benchTimeline{start: start, end: end, bucket: bucket, msgs: make([]uint64, buckets)}
}

// add counts messages in the bucket of the instant at, unless the window does
// not contain it.
func (t *benchTimeline) add(at time.Time, messages int) {
	if t == nil || at.Before(t.start) || !at.Before(t.end) {
		return
	}
	t.msgs[min(int(at.Sub(t.start)/t.bucket), len(t.msgs)-1)] += uint64(messages)
}

// operationLoop runs its operation back to back until end. An operation
// counts when it finishes inside [start, end), whenever it started; the
// messages of one that succeeds count when they moved inside it, whenever it
// finished.
type operationLoop struct {
	operation benchOperation
	// now reads the time, or is nil for time.Now.
	now func() time.Time
}

func (l operationLoop) work(ctx context.Context, w *benchWorker, start, end time.Time) {
	operation := l.operation
	defer operation.close()
	now := l.now
	if now == nil {
		now = time.Now
	}
	moments := newBenchMoments(w, now)
	for {
		began := now()
		w.sampler.observe(began)
		if !began.Before(end) {
			return
		}
		moments.times = moments.times[:0]
		messages, err := operation.run(ctx, moments)
		if err == nil && len(moments.times) == 0 {
			// Before finished is read, so that an operation that ends in the
			// window is delivered before the end sample.
			w.delivered.Add(uint64(messages))
		}
		finished := now()
		inWindow := !finished.Before(start) && finished.Before(end)
		if err != nil {
			if inWindow {
				w.errors++
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(benchErrorBackoff):
			}
			continue
		}
		if inWindow {
			w.record(finished.Sub(began))
			if lossy, ok := operation.(lossyOperation); ok {
				w.lost += uint64(lossy.lost())
			}
		}
		if len(moments.times) > 0 {
			w.count(moments.times, start, end)
		} else if inWindow {
			w.messages += uint64(messages)
			w.timeline.add(finished, messages)
		}
	}
}

// wireCounter is a qlog trace that sums the sizes of the QUIC packets a client
// connection sends and receives, and counts the DATAGRAM frames it receives.
// It is the only per-connection counter quic-go exposes: Conn has no
// statistics API.
type wireCounter struct {
	sent     atomic.Uint64
	received atomic.Uint64
	// datagramFrames counts the DATAGRAM frames received.
	datagramFrames atomic.Uint64
}

func (c *wireCounter) AddProducer() qlogwriter.Recorder { return c }

func (c *wireCounter) SupportsSchemas(schema string) bool { return schema == qlog.EventSchema }

func (c *wireCounter) RecordEvent(event qlogwriter.Event) {
	switch event := event.(type) {
	case qlog.PacketSent:
		c.sent.Add(uint64(event.Raw.Length))
	case qlog.PacketReceived:
		c.received.Add(uint64(event.Raw.Length))
		for _, frame := range event.Frames {
			if _, ok := frame.Frame.(*qlog.DatagramFrame); ok {
				c.datagramFrames.Add(1)
			}
		}
	}
}

func (*wireCounter) Close() error { return nil }

func (c *wireCounter) total() uint64 { return c.sent.Load() + c.received.Load() }

// quicConfig makes every connection report its packets to c.
func (c *wireCounter) quicConfig() *quic.Config {
	return &quic.Config{Tracer: func(context.Context, bool, quic.ConnectionID) qlogwriter.Trace { return c }}
}

type benchLatency struct {
	P50  float64 `json:"p50"`
	P90  float64 `json:"p90"`
	P99  float64 `json:"p99"`
	P999 float64 `json:"p999"`
}

// benchResult is the JSON line of bench/README.md.
type benchResult struct {
	Scenario      string  `json:"scenario"`
	Transport     string  `json:"transport"`
	Size          int     `json:"size"`
	MetadataSize  int     `json:"metadata_size"`
	MetadataScope string  `json:"metadata_scope"`
	Connections   int     `json:"connections"`
	Concurrency   int     `json:"concurrency"`
	DurationS     float64 `json:"duration_s"`
	Ops           uint64  `json:"ops"`
	Msgs          uint64  `json:"msgs"`
	Errors        uint64  `json:"errors"`
	OpsPerSec     float64 `json:"ops_per_sec"`
	MsgsPerSec    float64 `json:"msgs_per_sec"`
	BytesPerSec   float64 `json:"bytes_per_sec"`
	// LatencyUS is nil when no operation finished inside the window, but
	// messages moved there.
	LatencyUS *benchLatency `json:"latency_us,omitempty"`
	// KeyframeUS, for the video scenarios, are the percentiles of how long
	// after it was due each keyframe due in the window arrived, counting one
	// that never arrived at the end of its call, a lower bound.
	KeyframeUS *benchLatency `json:"keyframe_us,omitempty"`
	// Keyframes and KeyframesLost, for the video scenarios, count the
	// keyframes due in the window and those of them that never arrived.
	Keyframes       *uint64  `json:"keyframes,omitempty"`
	KeyframesLost   *uint64  `json:"keyframes_lost,omitempty"`
	WireBytesPerMsg *float64 `json:"wire_bytes_per_msg,omitempty"`
	// Lost counts the messages sent but not delivered, which only the
	// unreliable scenarios can have.
	Lost uint64 `json:"lost"`
	// Rate is the messages per second each worker sends, which only the paced
	// scenarios have.
	Rate float64 `json:"rate,omitempty"`
	// PauseS is the seconds between bursts, and BusyS the seconds the
	// workers spent in bursts inside the window, summed over the workers,
	// which only burst-stream reports.
	PauseS *float64 `json:"pause_s,omitempty"`
	BusyS  *float64 `json:"busy_s,omitempty"`
	// BulkMsgs counts the responses the bulk calls of paced-bulk and
	// paced-background received over the whole run, warmup included, which
	// only those scenarios report.
	BulkMsgs    *uint64 `json:"bulk_msgs,omitempty"`
	Payload     string  `json:"payload"`
	Compression string  `json:"compression"`
	// Validation is the rules the requests carried, and ClientValidation
	// whether the client checked them, which only the validation scenarios
	// have.
	Validation       string `json:"validation,omitempty"`
	ClientValidation string `json:"client_validation,omitempty"`
	// Slow counts the measured operations, or paced messages, slower than
	// --slow-us, and is nil without it.
	Slow *uint64 `json:"slow,omitempty"`
	// Timeline counts the messages delivered in each interval of the window,
	// and is nil without --timeline-ms.
	Timeline *benchTimelineResult `json:"timeline,omitempty"`
}

// benchTimelineResult is the timeline field of the result line.
type benchTimelineResult struct {
	StartUnixUS int64    `json:"start_unix_us"`
	BucketMS    int      `json:"bucket_ms"`
	Msgs        []uint64 `json:"msgs"`
}

// runBench connects, runs the scenario for the warmup and the measured window
// and prints the result as one JSON line to out.
func runBench(ctx context.Context, config benchConfig, out io.Writer) error {
	// Only the QUIC client exposes byte counters; QMux dials its own TLS
	// connection, which the client cannot observe.
	var wire *wireCounter
	// stream-zstd stream-compresses with zstd alone, without field compression.
	dialOptions := trevrpc.DialOptions{DisableFieldCompression: config.compression == "stream-zstd"}
	if config.transport == "quic" {
		wire = new(wireCounter)
		dialOptions.QUICConfig = wire.quicConfig()
	}
	if config.usesDictionary() {
		compression, err := interopCompression(config.dictionary)
		if err != nil {
			return err
		}
		dialOptions.Compression = compression
	}
	dialOptions.Validator = config.requestValidator()
	if config.metadataScope == "connection" {
		dialOptions.ConnectionMetadata = config.padMetadata()
	}
	channels := make([]*trevrpc.Channel, config.connections)
	clients := make([]benchClients, config.connections)
	for i := range channels {
		channel, err := config.dial(ctx, dialOptions)
		if err != nil {
			return err
		}
		defer closeQuietly(channel)
		channels[i] = channel
		clients[i] = benchClients{
			channel:    channel,
			echo:       interoppb.NewEchoClient(channel),
			unreliable: interoppb.NewUnreliableEchoClient(channel),
			compressed: interoppb.NewCompressedEchoClient(channel),
			live:       interoppb.NewLiveBenchClient(channel),
		}
	}
	// The result reports the transport the channels connected over, not the
	// one they are on when the run ends, which is none while they reconnect.
	kinds := make([]trevrpc.TransportKind, len(channels))
	for i, channel := range channels {
		kinds[i] = channel.Transport()
	}
	transport, err := connectedTransport(config.transport, kinds)
	if err != nil {
		return err
	}

	warmup := time.Duration(config.warmup * float64(time.Second))
	window := time.Duration(config.duration * float64(time.Second))
	start := time.Now().Add(warmup)
	end := start.Add(window)
	opCtx, cancel := context.WithDeadline(ctx, end.Add(benchGrace))
	defer cancel()

	workers := make([]benchWorker, config.concurrency)
	var sampler *wireSampler
	bulkOptions, bulk := config.bulkOptions()
	// The bulk calls' bytes would count against the paced messages, and the live
	// scenarios report no wire bytes.
	if wire != nil && !bulk && !config.live() {
		sampler = &wireSampler{wire: wire, workers: workers, start: start, end: end}
	}
	var bulkReceived atomic.Uint64
	if bulk {
		bulkCtx, stopBulk := context.WithCancel(opCtx)
		var bulkGroup sync.WaitGroup
		for _, client := range clients {
			bulkGroup.Go(func() { runBulk(bulkCtx, client.echo, bulkOptions, &bulkReceived) })
		}
		defer bulkGroup.Wait()
		defer stopBulk()
	}
	var group sync.WaitGroup
	for i := range workers {
		workers[i].sampler = sampler
		workers[i].slowAfter = time.Duration(config.slowUS) * time.Microsecond
		if config.timelineMS > 0 {
			workers[i].timeline = newBenchTimeline(start, end, time.Duration(config.timelineMS)*time.Millisecond)
		}
		workload := benchScenarios[config.scenario](clients[i%len(clients)], config, newBenchPayload(config.payload, config.size, i))
		group.Go(func() { workload.work(opCtx, &workers[i], start, end) })
	}
	waitErr := sleepUntil(ctx, start)
	if waitErr == nil {
		sampler.observe(time.Now())
		waitErr = sleepUntil(ctx, end)
	}
	if waitErr == nil {
		sampler.observe(time.Now())
	}
	if waitErr != nil {
		cancel()
	}
	group.Wait()
	if waitErr != nil {
		return waitErr
	}

	result, err := summarize(config, transport, window, workers)
	if err != nil {
		return err
	}
	if sampler != nil {
		result.WireBytesPerMsg = sampler.sample().perMessage(result.Msgs)
	}
	if bulk {
		received := bulkReceived.Load()
		result.BulkMsgs = &received
	}
	return json.NewEncoder(out).Encode(result)
}

// wireSampler samples the client's wire bytes and the messages that moved at
// the start and at the end of the measured window, so the bytes are divided
// by the messages of the same interval. Whoever first sees a boundary pass
// takes its sample: the main goroutine when its timer fires, or a worker about
// to start an operation or send a paced message. A busy machine delays the
// timer, but a message counts as delivered once it has moved, by when its
// bytes have, and a paced message once its echo has arrived, after its bytes.
// A nil sampler samples nothing.
type wireSampler struct {
	wire          *wireCounter
	workers       []benchWorker
	start, end    time.Time
	begin, finish sync.Once
	// at holds the wire bytes and the delivered messages of the start and the
	// end sample.
	at [2]wireSample
}

// observe takes the sample of each boundary that now has passed, unless it is
// already taken. The start sample is always taken before the end sample.
func (s *wireSampler) observe(now time.Time) {
	if s == nil || now.Before(s.start) {
		return
	}
	s.begin.Do(func() { s.at[0] = s.snapshot() })
	if !now.Before(s.end) {
		s.finish.Do(func() { s.at[1] = s.snapshot() })
	}
}

func (s *wireSampler) snapshot() wireSample {
	var delivered uint64
	for i := range s.workers {
		delivered += s.workers[i].delivered.Load()
	}
	return wireSample{bytes: s.wire.total(), delivered: delivered}
}

// sample returns what changed between the two samples, once both are taken.
func (s *wireSampler) sample() wireSample {
	return wireSample{
		bytes:     s.at[1].bytes - s.at[0].bytes,
		delivered: s.at[1].delivered - s.at[0].delivered,
	}
}

// wireSample is the bytes the client's connections carried between two
// instants, and the messages delivered between them.
type wireSample struct {
	bytes, delivered uint64
}

// perMessage divides the sample's bytes by the messages delivered in its
// interval. A sampler starved until the window had passed sees none; the
// window's messages, windowed, are then the only count there is. It is nil
// when there were none at all.
func (s wireSample) perMessage(windowed uint64) *float64 {
	messages := s.delivered
	if messages == 0 {
		messages = windowed
	}
	if messages == 0 {
		return nil
	}
	perMsg := float64(s.bytes) / float64(messages)
	return &perMsg
}

// sleepUntil waits for t, or fails when ctx ends first.
func sleepUntil(ctx context.Context, t time.Time) error {
	timer := time.NewTimer(time.Until(t))
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// connectedTransport returns the transport every channel connected over,
// given each channel's, which must be the one --transport pins: "quic" for
// native QUIC, "tcp" for QMux over TLS. A channel with none lost its
// connection before the run, which run.py retries as a failed connect; a
// channel on another transport fails the run.
func connectedTransport(pinned string, kinds []trevrpc.TransportKind) (trevrpc.TransportKind, error) {
	want := trevrpc.TransportQUIC
	if pinned == "tcp" {
		want = trevrpc.TransportQMux
	}
	for _, kind := range kinds {
		switch kind {
		case want:
		case "":
			return "", errors.New("bench: could not connect: a channel lost its connection before the run")
		default:
			return "", fmt.Errorf("bench: --transport %s connected over %s", pinned, kind)
		}
	}
	return want, nil
}

// summarize turns what the workers measured into the result line.
func summarize(config benchConfig, transport trevrpc.TransportKind, window time.Duration, workers []benchWorker) (benchResult, error) {
	var latencies, keyframes []time.Duration
	var messages, lost, keyframesLost, failures, slow, operations uint64
	var busy time.Duration
	var timeline *benchTimelineResult
	for i := range workers {
		w := &workers[i]
		latencies = append(latencies, w.latencies...)
		keyframes = append(keyframes, w.keyframes...)
		keyframesLost += w.keyframesLost
		slow += w.slow
		if t := w.timeline; t != nil {
			if timeline == nil {
				timeline = &benchTimelineResult{StartUnixUS: t.start.UnixMicro(), BucketMS: config.timelineMS, Msgs: make([]uint64, len(t.msgs))}
			}
			for j, count := range t.msgs {
				timeline.Msgs[j] += count
			}
		}
		messages += w.messages
		lost += w.lost
		failures += w.errors
		operations += w.operations
		busy += w.busy
	}
	if len(latencies) == 0 && messages == 0 {
		return benchResult{}, fmt.Errorf("no operation completed in the %s measured window (%d failed)", window, failures)
	}
	slices.Sort(latencies)
	slices.Sort(keyframes)
	seconds := window.Seconds()
	// A live scenario's latencies are the staleness samples, one per millisecond
	// of the window; its operations are the frames that arrived.
	ops := uint64(len(latencies))
	if config.live() {
		ops = messages
	}
	// A burst's latencies are its echoes', and only the time in bursts counts
	// towards its messages per second: the messages over each worker's mean
	// busy time, a worker's rate within its bursts times the workers.
	msgsPerSec := float64(messages) / seconds
	var pause, busySeconds *float64
	if config.burst() {
		ops = operations
		msgsPerSec = 0
		if busy > 0 {
			msgsPerSec = float64(messages) / (busy.Seconds() / float64(config.concurrency))
		}
		pause, busySeconds = &config.pause, new(float64)
		*busySeconds = busy.Seconds()
	}
	var rate float64
	if config.paced() || config.live() {
		rate = config.rate
	}
	var validation, clientValidation string
	if config.validated() {
		validation, clientValidation = config.validation, config.clientValidation
	}
	var slowCount *uint64
	if config.slowUS > 0 {
		slowCount = &slow
	}
	return benchResult{
		Scenario:         config.scenario,
		Transport:        string(transport),
		Size:             config.size,
		MetadataSize:     config.metadata,
		MetadataScope:    config.metadataScope,
		Connections:      config.connections,
		Concurrency:      config.concurrency,
		DurationS:        seconds,
		Ops:              ops,
		Msgs:             messages,
		Lost:             lost,
		Rate:             rate,
		PauseS:           pause,
		BusyS:            busySeconds,
		Payload:          config.payload,
		Compression:      config.compression,
		Validation:       validation,
		ClientValidation: clientValidation,
		Slow:             slowCount,
		Timeline:         timeline,
		Errors:           failures,
		OpsPerSec:        float64(ops) / seconds,
		MsgsPerSec:       msgsPerSec,
		BytesPerSec:      msgsPerSec * config.meanFrameSize(),
		LatencyUS:        latencyPercentiles(latencies),
		KeyframeUS:       config.keyframeLatencies(keyframes),
		Keyframes:        config.keyframeCount(uint64(len(keyframes))),
		KeyframesLost:    config.keyframeCount(keyframesLost),
	}, nil
}

// latencyPercentiles returns the percentiles of sorted latencies, or nil
// when there are none.
func latencyPercentiles(sorted []time.Duration) *benchLatency {
	if len(sorted) == 0 {
		return nil
	}
	return &benchLatency{
		P50:  percentileUS(sorted, 0.50),
		P90:  percentileUS(sorted, 0.90),
		P99:  percentileUS(sorted, 0.99),
		P999: percentileUS(sorted, 0.999),
	}
}

// percentileUS returns the nearest-rank percentile p of sorted latencies in
// microseconds.
func percentileUS(sorted []time.Duration, p float64) float64 {
	rank := max(int(math.Ceil(p*float64(len(sorted)))), 1)
	return float64(sorted[rank-1]) / float64(time.Microsecond)
}
