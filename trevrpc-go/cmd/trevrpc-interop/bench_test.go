package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
	"trev.zip/llc/trevrpc/trevrpc-go/cmd/trevrpc-interop/interoppb"
)

// startBenchServer runs the server subcommand in-process, with extra flags,
// and returns the certificate file and the server's listening line.
func startBenchServer(t *testing.T, extra ...string) (certFile string, ports listeningLine) {
	t.Helper()
	certFile, keyFile := writeTestCertificate(t)
	stdinReader, stdinWriter := io.Pipe()
	stdoutReader, stdoutWriter := io.Pipe()
	var stderr bytes.Buffer
	exit := make(chan int, 1)
	go func() {
		exit <- run(append([]string{"server", "--cert", certFile, "--key", keyFile}, extra...), stdinReader, stdoutWriter, &stderr)
		_ = stdoutWriter.Close()
	}()
	t.Cleanup(func() {
		_ = stdinWriter.Close()
		select {
		case code := <-exit:
			if code != 0 {
				t.Errorf("server exit code = %d (stderr: %s)", code, stderr.String())
			}
		case <-time.After(10 * time.Second):
			t.Error("server did not stop after stdin reached EOF")
		}
	})
	line, err := bufio.NewReader(stdoutReader).ReadString('\n')
	if err != nil {
		t.Fatalf("server did not print its listening line: %v (stderr: %s)", err, stderr.String())
	}
	if err := json.Unmarshal([]byte(line), &ports); err != nil {
		t.Fatalf("listening line %q: %v", line, err)
	}
	return certFile, ports
}

// benchStarvedRetries is how many more times benchRetryingStarved runs a bench
// that completed no operation in its measured window. Keep it in step with
// RETRIES in bench/run.py, the baseline smoke tests, the Rust self-interop
// tests and the Erlang bench tests.
const benchStarvedRetries = 2

// benchSlots bounds how many benches run at once, whatever -parallel allows.
// The bench tests run their subtests in parallel, and each bench keeps its
// workers busy back to back, so a few at once already fill the machine. With
// dozens at once on a many-core machine under load, and more so under the
// race detector, the goroutines that time each window wake late: windows
// complete no operation, paced echoes miss their deadline and the wire bytes
// are counted over a shorter span than the operations. Four held up in race
// runs on a machine at a load average of 60 to 100, where eight still ran a
// window again. The baseline smoke tests (bench/baseline/go/smoke_test.go) have
// the same bound for the same reason, duplicated because that module does not
// depend on trevrpc-go; change both together.
var benchSlots = make(chan struct{}, 4)

// benchLine runs the bench subcommand through benchRetryingStarved and returns
// its result line, failing the test if it does not succeed.
func benchLine(t *testing.T, args ...string) string {
	t.Helper()
	stdout, err := benchRetryingStarved(t, args)
	if err != nil {
		t.Fatal(err)
	}
	return stdout
}

// benchRetryingStarved runs the bench subcommand and returns its stdout. A run
// that completed no operation in its measured window while no call failed runs
// again up to benchStarvedRetries times. The tests keep the windows to a few
// tenths of a second, so on a machine saturated by other builds the workers
// may not fit a single call inside one, which says nothing about the code
// under test. Every other failure is returned at once, and a bench that never
// completes an operation still fails.
func benchRetryingStarved(t *testing.T, args []string) (string, error) {
	t.Helper()
	for attempt := 0; ; attempt++ {
		var stdout, stderr bytes.Buffer
		benchSlots <- struct{}{}
		code := run(args, strings.NewReader(""), &stdout, &stderr)
		<-benchSlots
		if code == 0 {
			return stdout.String(), nil
		}
		if attempt < benchStarvedRetries && benchStarved(stderr.String()) {
			t.Logf("%s; running the bench again", lastLine(stderr.String()))
			continue
		}
		return "", fmt.Errorf("bench %v: exit code = %d\nstdout:\n%s\nstderr:\n%s", args[1:], code, stdout.String(), stderr.String())
	}
}

// benchStarved reports whether a bench's stderr ends by saying that no
// operation completed in its measured window and none failed.
func benchStarved(stderr string) bool {
	line := lastLine(stderr)
	return strings.Contains(line, "no operation completed in the") && strings.HasSuffix(line, "measured window (0 failed)")
}

// scriptedOperation stands in for the operation it wraps, which it only
// closes: every run fails with err, or carries one message after delay.
type scriptedOperation struct {
	benchOperation
	delay time.Duration
	err   error
}

func (o scriptedOperation) run(ctx context.Context, _ *benchMoments) (int, error) {
	if o.err != nil {
		return 0, o.err
	}
	if err := sleepUntil(ctx, time.Now().Add(o.delay)); err != nil {
		return 0, err
	}
	return 1, nil
}

// TestBenchRetryingStarvedRunsOnlyAStarvedBenchAgain scripts every run of a
// one-worker unary bench, so that none depends on how busy the machine is: a
// starved run's every call outlasts the whole run, so none fits in its window,
// a failing run's every call fails, and a fast run's calls take a millisecond
// without a round trip.
func TestBenchRetryingStarvedRunsOnlyAStarvedBenchAgain(t *testing.T) {
	certFile, ports := startBenchServer(t)
	const warmup, duration = 50 * time.Millisecond, 200 * time.Millisecond
	starved := scriptedOperation{delay: 2 * (warmup + duration)}
	failing := scriptedOperation{err: errors.New("scripted failure")}
	fast := scriptedOperation{delay: time.Millisecond}
	unary := benchScenarios["unary"]
	t.Cleanup(func() { benchScenarios["unary"] = unary })
	for _, test := range []struct {
		name    string
		script  []scriptedOperation
		wantErr *regexp.Regexp
	}{
		{name: "fast", script: []scriptedOperation{fast}},
		{name: "starved once", script: []scriptedOperation{starved, fast}},
		{name: "starved twice", script: []scriptedOperation{starved, starved, fast}},
		{name: "always starved", script: []scriptedOperation{starved, starved, starved}, wantErr: regexp.MustCompile(`no operation completed in the 200ms measured window \(0 failed\)`)},
		{name: "failing", script: []scriptedOperation{failing}, wantErr: regexp.MustCompile(`no operation completed in the 200ms measured window \([1-9][0-9]* failed\)`)},
	} {
		t.Run(test.name, func(t *testing.T) {
			runs := 0
			benchScenarios["unary"] = func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
				workload := unary(clients, config, payload).(operationLoop)
				operation := fast
				if runs++; runs <= len(test.script) {
					operation = test.script[runs-1]
				}
				operation.benchOperation = workload.operation
				workload.operation = operation
				return workload
			}
			_, err := benchRetryingStarved(t, []string{
				"bench",
				"--addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.Native)),
				"--ca", certFile,
				"--scenario", "unary",
				"--concurrency", "1",
				"--duration", strconv.FormatFloat(duration.Seconds(), 'f', -1, 64),
				"--warmup", strconv.FormatFloat(warmup.Seconds(), 'f', -1, 64),
			})
			if runs != len(test.script) {
				t.Errorf("ran the bench %d times, want %d", runs, len(test.script))
			}
			switch {
			case test.wantErr == nil && err != nil:
				t.Errorf("err = %v, want success", err)
			case test.wantErr != nil && (err == nil || !test.wantErr.MatchString(err.Error())):
				t.Errorf("err = %v, want one matching %q", err, test.wantErr)
			}
		})
	}
}

// TestBenchScenariosReportTheContractFields runs every scenario over each
// transport and checks its result line against the contract.
//
// The bench tests run their subtests in parallel, each bench on channels of
// its own to the test's server, since a bench spends most of its time waiting
// out a fixed window. benchSlots bounds how many benches run at once, and a
// window that still completes no operation runs again in benchLine. The
// subtests only read benchScenarios, and the tests that swap its entries never
// run alongside them: those are top-level tests without t.Parallel, which run
// one after another and restore the map in a cleanup before the next starts.
func TestBenchScenariosReportTheContractFields(t *testing.T) {
	certFile, ports := startBenchServer(t)
	const size, messages = 100, 5

	for _, tc := range []struct {
		transport     string
		wantTransport string
		wantWire      bool
	}{
		{"quic", "quic", true},
		{"tcp", "qmux", false},
	} {
		for _, scenario := range []string{"unary", "server-stream", "client-stream", "bidi", "unreliable-server-stream", "unreliable-client-stream", "paced", "unreliable-paced", "burst-stream"} {
			// A metadata size of 0 sends no metadata; the others send one entry
			// of that many bytes, the largest being the limit.
			for _, metadataSize := range []int{0, 300, benchMaxMetadataSize} {
				if metadataSize == benchMaxMetadataSize && scenario != "unary" {
					continue
				}
				t.Run(fmt.Sprintf("%s/%s/md%d", tc.transport, scenario, metadataSize), func(t *testing.T) {
					t.Parallel()
					args := []string{
						"bench",
						"--addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.Native)),
						"--tcp-addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.QMux)),
						"--ca", certFile,
						"--transport", tc.transport,
						"--scenario", scenario,
						"--size", strconv.Itoa(size),
						"--metadata-size", strconv.Itoa(metadataSize),
						"--messages", strconv.Itoa(messages),
						"--rate", "1000",
						"--pause", "0.02",
						"--concurrency", "2",
						"--duration", "0.2",
						"--warmup", "0.05",
					}
					stdout := benchLine(t, args...)
					checkBenchLine(t, stdout, scenario, tc.wantTransport, size, metadataSize, messages, tc.wantWire, false)
					checkBenchModes(t, stdout, "repeat", "none")
				})
			}
		}
	}
}

// TestBenchBulkScenariosRunPacedNextToABulkCall runs paced-bulk and
// paced-background over both transports: they report what paced does, without
// wire bytes, which the bulk call would swamp, and the responses the bulk call
// received, which a run without one would not have.
func TestBenchBulkScenariosRunPacedNextToABulkCall(t *testing.T) {
	certFile, ports := startBenchServer(t)
	for _, transport := range []string{"quic", "tcp"} {
		for _, scenario := range []string{"paced-bulk", "paced-background"} {
			t.Run(transport+"/"+scenario, func(t *testing.T) {
				t.Parallel()
				stdout := benchLine(t,
					"bench",
					"--addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.Native)),
					"--tcp-addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.QMux)),
					"--ca", certFile,
					"--transport", transport,
					"--scenario", scenario,
					"--rate", "1000",
					"--concurrency", "2",
					"--duration", "0.2",
					"--warmup", "0.05",
				)
				var got map[string]any
				if err := json.Unmarshal([]byte(stdout), &got); err != nil {
					t.Fatalf("stdout %q is not JSON: %v", stdout, err)
				}
				ops, _ := got["ops"].(float64)
				msgs, _ := got["msgs"].(float64)
				lost, _ := got["lost"].(float64)
				// Two workers at 1000 messages per second schedule about 400
				// in the window, each either delivered or lost.
				if got["scenario"] != scenario || ops < 1 || msgs != ops || msgs+lost < 300 || msgs+lost > 500 {
					t.Errorf("scenario, ops, msgs, lost = %v, %v, %v, %v, want %s, msgs = ops and about 400 messages", got["scenario"], ops, msgs, lost, scenario)
				}
				if got["rate"] != 1000.0 || got["errors"] != 0.0 {
					t.Errorf("rate, errors = %v, %v, want 1000, 0", got["rate"], got["errors"])
				}
				if bulk, _ := got["bulk_msgs"].(float64); bulk < 1 {
					t.Errorf("bulk_msgs = %v, want the bulk call's responses", got["bulk_msgs"])
				}
				if _, has := got["wire_bytes_per_msg"]; has {
					t.Errorf("wire_bytes_per_msg = %v, want none next to a bulk call", got["wire_bytes_per_msg"])
				}
			})
		}
	}
}

// TestBenchPacedWireBytesCountLateMessagesWhenEchoed holds back three of four
// paced workers until the end sample is taken and checks that the wire bytes
// are still divided by the messages delivered while they were counted: the
// held back messages count as delivered, but their bytes are not in the
// window. The workers are held back either before they open their stream, so
// they send the window's messages in a burst after it, or after they record
// each send, so the window's messages leave after it although they were sent
// in it, as when the whole process stalls just before the end sample. It runs
// paced, whose stream delivers every held back message; unreliable-paced
// counts the same way but may drop its datagrams.
//
// The held back messages are released as soon as the end sample is taken, so
// that even the first of the window's, recorded about duration before, are
// echoed well within pacedDeadline.
func TestBenchPacedWireBytesCountLateMessagesWhenEchoed(t *testing.T) {
	certFile, ports := startBenchServer(t)
	const size, warmup, duration = 100, 50 * time.Millisecond, 100 * time.Millisecond
	pace := benchScenarios["paced"]
	t.Cleanup(func() { benchScenarios["paced"] = pace })
	for _, test := range []struct {
		name string
		// hold returns the worker's open, held back by pastEnd, which returns
		// once the end sample has been taken.
		hold func(open openBidi, pastEnd func(context.Context) error) openBidi
	}{
		{name: "stream opened late", hold: func(open openBidi, pastEnd func(context.Context) error) openBidi {
			opened := false
			return func(ctx context.Context, options ...trevrpc.CallOption) (trevrpc.BidirectionalStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse], error) {
				if !opened {
					opened = true
					if err := pastEnd(ctx); err != nil {
						return nil, err
					}
				}
				return open(ctx, options...)
			}
		}},
		{name: "messages sent late", hold: func(open openBidi, pastEnd func(context.Context) error) openBidi {
			return func(ctx context.Context, options ...trevrpc.CallOption) (trevrpc.BidirectionalStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse], error) {
				call, err := open(ctx, options...)
				if err != nil {
					return nil, err
				}
				return holdSends(ctx, call, pastEnd), nil
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			workers := 0
			benchScenarios["paced"] = func(clients benchClients, config benchConfig, payload benchPayload) benchWorkload {
				workload := pace(clients, config, payload).(*pacedWorkload)
				if workers++; workers == 1 {
					return workload
				}
				return heldWorkload{pacedWorkload: workload, hold: test.hold}
			}
			var stdout, stderr bytes.Buffer
			args := []string{
				"bench",
				"--addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.Native)),
				"--ca", certFile,
				"--scenario", "paced",
				"--size", strconv.Itoa(size),
				"--rate", "1000",
				"--concurrency", "4",
				"--duration", strconv.FormatFloat(duration.Seconds(), 'f', -1, 64),
				"--warmup", strconv.FormatFloat(warmup.Seconds(), 'f', -1, 64),
			}
			if code := run(args, strings.NewReader(""), &stdout, &stderr); code != 0 {
				t.Fatalf("exit code = %d\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
			}
			var got struct {
				Msgs            uint64
				WireBytesPerMsg float64 `json:"wire_bytes_per_msg"`
			}
			if err := json.Unmarshal(stdout.Bytes(), &got); err != nil {
				t.Fatalf("stdout %q is not JSON: %v", stdout.String(), err)
			}
			// Each worker schedules about 100 messages in the window, so more
			// than that means the held back workers' messages were delivered and
			// counted.
			if got.Msgs <= 150 {
				t.Errorf("msgs = %d, want the held back workers' messages delivered too", got.Msgs)
			}
			if got.WireBytesPerMsg < size {
				t.Errorf("wire_bytes_per_msg = %v, want at least the %d payload bytes", got.WireBytesPerMsg, size)
			}
		})
	}
}

// heldWorkload is a paced workload whose open hold holds back until the end
// sample has been taken.
type heldWorkload struct {
	*pacedWorkload
	hold func(open openBidi, pastEnd func(context.Context) error) openBidi
}

func (h heldWorkload) work(ctx context.Context, w *benchWorker, start, end time.Time) {
	h.open = h.hold(h.open, func(ctx context.Context) error {
		if err := sleepUntil(ctx, end); err != nil {
			return err
		}
		// Takes the end sample unless the main goroutine already has; either
		// way it has been taken once observe returns.
		w.sampler.observe(time.Now())
		return nil
	})
	h.pacedWorkload.work(ctx, w, start, end)
}

// heldCall is a Bidi call whose Send queues its request, which goes out on
// the call, in order, only once release returns: a transport stalled after
// the sender recorded each send. Close stops it whatever it is doing.
type heldCall struct {
	trevrpc.BidirectionalStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse]
	// ctx ends when the call's context does or the call is closed.
	ctx    context.Context
	cancel context.CancelFunc
	queue  chan *interoppb.EchoRequest
	// closeSend closes queue once.
	closeSend sync.Once
	// sent receives the first error of releasing and sending the queued
	// requests, or nil, once the queue is closed and drained, or ctx's error
	// once ctx ends.
	sent chan error
}

func holdSends(ctx context.Context, call trevrpc.BidirectionalStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse], release func(context.Context) error) *heldCall {
	ctx, cancel := context.WithCancel(ctx)
	held := &heldCall{BidirectionalStreamingCall: call, ctx: ctx, cancel: cancel, queue: make(chan *interoppb.EchoRequest, 4096), sent: make(chan error, 1)}
	go func() {
		err := release(ctx)
		for {
			select {
			case request, ok := <-held.queue:
				if !ok {
					held.sent <- err
					return
				}
				if err == nil {
					err = call.Send(request)
				}
			case <-ctx.Done():
				held.sent <- ctx.Err()
				return
			}
		}
	}()
	return held
}

func (c *heldCall) Send(request *interoppb.EchoRequest) error {
	select {
	case c.queue <- request:
		return nil
	case <-c.ctx.Done():
		return c.ctx.Err()
	}
}

func (c *heldCall) CloseSend() error {
	c.closeSend.Do(func() { close(c.queue) })
	if err := <-c.sent; err != nil {
		return err
	}
	return c.BidirectionalStreamingCall.CloseSend()
}

func (c *heldCall) Close() error {
	c.cancel()
	return c.BidirectionalStreamingCall.Close()
}

// TestPacedSenderTakesTheEndSampleBeforeSendingAfterTheWindow has a paced
// sender wake after the window, as after a stall the main goroutine has not
// caught up with: the end sample must be taken before each send, so the
// backlog's bytes are not in it.
func TestPacedSenderTakesTheEndSampleBeforeSendingAfterTheWindow(t *testing.T) {
	end := time.Now().Add(-time.Second)
	wire := new(wireCounter)
	wire.sent.Store(42)
	workers := make([]benchWorker, 1)
	sampler := &wireSampler{wire: wire, workers: workers, start: end.Add(-time.Second), end: end}
	var sends, unsampled int
	call := &scriptedBidi{send: func(*interoppb.EchoRequest) {
		// The sender's goroutine takes the samples, so it may read them.
		sends++
		if sampler.at[1].bytes != 42 {
			unsampled++
		}
	}, done: make(chan struct{})}
	p := &pacedWorkload{
		open: func(context.Context, ...trevrpc.CallOption) (trevrpc.BidirectionalStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse], error) {
			return call, nil
		},
		payload:  newBenchPayload("repeat", 100, 0),
		interval: time.Millisecond,
	}
	const total = 3
	schedule := pacedSchedule{base: time.Now(), sent: make([]atomic.Int64, total), rtts: []time.Duration{-1, -1, -1}, delivered: &workers[0].delivered, sampler: sampler}
	next, err := p.stream(t.Context(), &schedule, 0)
	if next != total || err != nil {
		t.Fatalf("stream = %d, %v, want %d, nil", next, err, total)
	}
	if sends != total || unsampled != 0 {
		t.Fatalf("%d of %d sends happened before the end sample, want none of %d", unsampled, sends, total)
	}
}

// scriptedBidi is a Bidi call that hands each request to send and ends its
// responses when its request stream is closed. Its other methods are not
// implemented.
type scriptedBidi struct {
	trevrpc.BidirectionalStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse]
	send func(*interoppb.EchoRequest)
	done chan struct{}
	once sync.Once
}

func (c *scriptedBidi) Send(request *interoppb.EchoRequest) error {
	c.send(request)
	return nil
}

func (c *scriptedBidi) Recv() (*interoppb.EchoResponse, error) {
	<-c.done
	return nil, io.EOF
}

func (c *scriptedBidi) CloseSend() error {
	c.once.Do(func() { close(c.done) })
	return nil
}

func (c *scriptedBidi) Close() error { return c.CloseSend() }

// TestBenchValidationScenariosCallEveryRequestType runs the validation
// scenarios with each --validation and --client-validation value and checks
// that the result names them. The requests keep every rule, so the client's
// check passes them all.
func TestBenchValidationScenariosCallEveryRequestType(t *testing.T) {
	certFile, ports := startBenchServer(t)
	const size, messages = 100, 5
	for _, scenario := range []string{"validation-unary", "validation-client-stream"} {
		for _, validation := range []string{"none", "standard", "cel"} {
			for _, clientValidation := range []string{"off", "on"} {
				t.Run(scenario+"/"+validation+"/client-"+clientValidation, func(t *testing.T) {
					t.Parallel()
					args := []string{
						"bench",
						"--addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.Native)),
						"--ca", certFile,
						"--scenario", scenario,
						"--validation", validation,
						"--client-validation", clientValidation,
						"--size", strconv.Itoa(size),
						"--messages", strconv.Itoa(messages),
						"--concurrency", "2",
						"--duration", "0.2",
						"--warmup", "0.05",
					}
					stdout := benchLine(t, args...)
					checkBenchLine(t, stdout, scenario, "quic", size, 0, messages, true, false)
					var got struct {
						Validation       string
						ClientValidation string `json:"client_validation"`
					}
					if err := json.Unmarshal([]byte(stdout), &got); err != nil {
						t.Fatal(err)
					}
					if got.Validation != validation || got.ClientValidation != clientValidation {
						t.Errorf("validation, client_validation = %q, %q, want %q, %q", got.Validation, got.ClientValidation, validation, clientValidation)
					}
				})
			}
		}
	}
}

// TestBenchSendsConnectionMetadata checks --metadata-scope connection, which
// sends the bench-pad entry as connection metadata.
func TestBenchSendsConnectionMetadata(t *testing.T) {
	certFile, ports := startBenchServer(t)
	for _, transport := range []string{"quic", "tcp"} {
		t.Run(transport, func(t *testing.T) {
			t.Parallel()
			args := []string{
				"bench",
				"--addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.Native)),
				"--tcp-addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.QMux)),
				"--ca", certFile,
				"--transport", transport,
				"--scenario", "unary",
				"--metadata-size", "300",
				"--metadata-scope", "connection",
				"--concurrency", "2",
				"--duration", "0.2",
				"--warmup", "0.05",
			}
			stdout := benchLine(t, args...)
			var got map[string]any
			if err := json.Unmarshal([]byte(stdout), &got); err != nil {
				t.Fatalf("result %q: %v", stdout, err)
			}
			if got["metadata_scope"] != "connection" || got["metadata_size"] != float64(300) || got["errors"] != float64(0) {
				t.Fatalf("result = %s", stdout)
			}
		})
	}
}

// TestBenchSpreadsWorkersOverConnections checks --connections, which gives
// the workers that many channels.
func TestBenchSpreadsWorkersOverConnections(t *testing.T) {
	certFile, ports := startBenchServer(t)
	for _, transport := range []string{"quic", "tcp"} {
		t.Run(transport, func(t *testing.T) {
			t.Parallel()
			args := []string{
				"bench",
				"--addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.Native)),
				"--tcp-addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.QMux)),
				"--ca", certFile,
				"--transport", transport,
				"--scenario", "unary",
				"--concurrency", "6",
				"--connections", "3",
				"--duration", "0.2",
				"--warmup", "0.05",
			}
			stdout := benchLine(t, args...)
			var got map[string]any
			if err := json.Unmarshal([]byte(stdout), &got); err != nil {
				t.Fatalf("result %q: %v", stdout, err)
			}
			if got["connections"] != float64(3) || got["errors"] != float64(0) || got["ops"] == float64(0) {
				t.Fatalf("result = %s", stdout)
			}
		})
	}
}

// checkBenchLine checks a result line against the contract. A compressed run
// may carry fewer wire bytes than its payload.
func checkBenchLine(t *testing.T, output, scenario, transport string, size, metadataSize, messages int, wantWire, compressed bool) {
	t.Helper()
	if strings.Count(output, "\n") != 1 {
		t.Fatalf("stdout = %q, want exactly one line", output)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(output), &got); err != nil {
		t.Fatalf("stdout %q is not JSON: %v", output, err)
	}
	number := func(key string) float64 {
		t.Helper()
		value, ok := got[key].(float64)
		if !ok {
			t.Fatalf("%s = %v, want a number in %s", key, got[key], output)
		}
		return value
	}
	if got["scenario"] != scenario || got["transport"] != transport {
		t.Errorf("scenario, transport = %v, %v, want %s, %s", got["scenario"], got["transport"], scenario, transport)
	}
	if number("size") != float64(size) || number("concurrency") != 2 {
		t.Errorf("size, concurrency = %v, %v", got["size"], got["concurrency"])
	}
	if number("metadata_size") != float64(metadataSize) {
		t.Errorf("metadata_size = %v, want %d", got["metadata_size"], metadataSize)
	}
	if number("duration_s") != 0.2 {
		t.Errorf("duration_s = %v, want 0.2", got["duration_s"])
	}
	ops, msgs, lost := number("ops"), number("msgs"), number("lost")
	perOp := 1.0
	if strings.HasSuffix(scenario, "stream") {
		perOp = float64(messages)
	}
	// A stream's messages count when they move inside the window, and its
	// call when it finishes there, so each of the 2 workers' calls that
	// straddle the window's start and its end moves msgs (and lost, counted
	// when the call finishes) up to a call's messages either way from ops
	// times the messages per call. The other scenarios' messages move when
	// their operation finishes.
	slack := 0.0
	switch scenario {
	case "server-stream", "client-stream", "validation-client-stream", "unreliable-server-stream", "burst-stream":
		slack = 2 * perOp
	}
	switch {
	case strings.HasSuffix(scenario, "paced"):
		// Each operation is one delivered message. Two workers at 1000
		// messages per second schedule about 400 in the window, each either
		// delivered or lost, and a stream loses none.
		if ops < 1 || msgs != ops || msgs+lost < 300 || msgs+lost > 500 || ((transport == "qmux" || scenario == "paced") && lost != 0) {
			t.Errorf("ops, msgs, lost = %v, %v, %v, want msgs = ops, about 400 messages and no loss on a stream", ops, msgs, lost)
		}
		if number("rate") != 1000 {
			t.Errorf("rate = %v, want 1000", got["rate"])
		}
	case got["rate"] != nil:
		t.Errorf("rate = %v, want none outside the paced scenarios", got["rate"])
	case strings.HasPrefix(scenario, "unreliable-"):
		// Every message is either delivered or lost, and TCP loses none.
		if ops < 1 || math.Abs(msgs+lost-ops*perOp) > slack || (transport == "qmux" && lost != 0) {
			t.Errorf("ops, msgs, lost = %v, %v, %v, want msgs + lost = %v per op within %v and no loss over QMux", ops, msgs, lost, perOp, slack)
		}
	case ops < 1 || math.Abs(msgs-ops*perOp) > slack || lost != 0:
		t.Errorf("ops, msgs, lost = %v, %v, %v, want msgs = %v per op within %v and no loss", ops, msgs, lost, perOp, slack)
	}
	if number("errors") != 0 {
		t.Errorf("errors = %v, want 0", got["errors"])
	}
	if _, has := got["validation"]; has != strings.HasPrefix(scenario, "validation-") {
		t.Errorf("validation = %v, want it in the validation scenarios only", got["validation"])
	}
	if _, has := got["client_validation"]; has != strings.HasPrefix(scenario, "validation-") {
		t.Errorf("client_validation = %v, want it in the validation scenarios only", got["client_validation"])
	}
	if want := ops / 0.2; number("ops_per_sec") != want {
		t.Errorf("ops_per_sec = %v, want %v", got["ops_per_sec"], want)
	}
	// burst-stream counts only the time in bursts, which the run reports
	// summed over its 2 workers, and with --pause 0.02 they spend most of the
	// window idle.
	window := 0.2
	if scenario == "burst-stream" {
		window = number("busy_s") / 2
		if window <= 0 || window >= 0.2 || number("pause_s") != 0.02 {
			t.Errorf("busy_s, pause_s = %v, %v, want each worker busy for part of the window, and 0.02", got["busy_s"], got["pause_s"])
		}
	} else if got["busy_s"] != nil || got["pause_s"] != nil {
		t.Errorf("busy_s, pause_s = %v, %v, want none outside burst-stream", got["busy_s"], got["pause_s"])
	}
	if want := msgs / window; math.Abs(number("msgs_per_sec")-want) > want*1e-9 {
		t.Errorf("msgs_per_sec = %v, want %v", got["msgs_per_sec"], want)
	}
	if want := number("msgs_per_sec") * float64(size); number("bytes_per_sec") != want {
		t.Errorf("bytes_per_sec = %v, want %v", got["bytes_per_sec"], want)
	}
	latency, ok := got["latency_us"].(map[string]any)
	if !ok {
		t.Fatalf("latency_us = %v, want an object", got["latency_us"])
	}
	previous := 0.0
	for _, key := range []string{"p50", "p90", "p99", "p999"} {
		value, ok := latency[key].(float64)
		if !ok || value <= 0 || value < previous {
			t.Errorf("latency_us.%s = %v, want a positive percentile no smaller than the one before", key, latency[key])
		}
		previous = value
	}
	wire, hasWire := got["wire_bytes_per_msg"]
	if hasWire != wantWire {
		t.Fatalf("wire_bytes_per_msg present = %v, want %v", hasWire, wantWire)
	}
	if hasWire {
		if value, ok := wire.(float64); !ok || value <= 0 || (!compressed && value < float64(size)) {
			t.Errorf("wire_bytes_per_msg = %v, want at least the %d payload bytes", wire, size)
		}
	}
}

// checkBenchModes checks the payload and compression fields of a result line.
func checkBenchModes(t *testing.T, output, payload, compression string) {
	t.Helper()
	var got struct{ Payload, Compression string }
	if err := json.Unmarshal([]byte(output), &got); err != nil {
		t.Fatalf("stdout %q is not JSON: %v", output, err)
	}
	if got.Payload != payload || got.Compression != compression {
		t.Errorf("payload, compression = %q, %q, want %q, %q", got.Payload, got.Compression, payload, compression)
	}
}

// TestBenchCompressionModesShrinkTheRecordsPayload runs bidi round trips of
// records messages over QUIC in every compression mode, against a server that
// holds the dictionary, and checks that each mode carries fewer bytes than
// none.
func TestBenchCompressionModesShrinkTheRecordsPayload(t *testing.T) {
	dictionary := writeTestDictionary(t)
	certFile, ports := startBenchServer(t, "--dictionary", dictionary)
	const size = 1024
	wire := make(map[string]float64)
	for _, compression := range []string{"none", "dictionary", "stream", "stream-dictionary"} {
		for _, scenario := range []string{"client-stream", "bidi"} {
			args := []string{
				"bench",
				"--addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.Native)),
				"--ca", certFile,
				"--scenario", scenario,
				"--size", strconv.Itoa(size),
				"--messages", "5",
				"--concurrency", "2",
				"--duration", "0.2",
				"--warmup", "0.1",
				"--payload", "records",
				"--compression", compression,
			}
			if compression == "dictionary" || compression == "stream-dictionary" {
				args = append(args, "--dictionary", dictionary)
			}
			stdout := benchLine(t, args...)
			checkBenchLine(t, stdout, scenario, "quic", size, 0, 5, true, compression != "none")
			checkBenchModes(t, stdout, "records", compression)
			if scenario == "bidi" {
				var result struct {
					WireBytesPerMsg float64 `json:"wire_bytes_per_msg"`
				}
				if err := json.Unmarshal([]byte(stdout), &result); err != nil {
					t.Fatal(err)
				}
				wire[compression] = result.WireBytesPerMsg
			}
		}
	}
	for _, compression := range []string{"dictionary", "stream", "stream-dictionary"} {
		if wire[compression] >= wire["none"] {
			t.Errorf("%s carried %.0f bytes per round trip, no fewer than none's %.0f", compression, wire[compression], wire["none"])
		}
	}
}

// closedAddr returns a loopback address that nothing listens on over TCP.
func closedAddr(t *testing.T) string {
	t.Helper()
	listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

// lastLine returns the last non-empty line of text.
func lastLine(text string) string {
	lines := strings.Split(strings.TrimSpace(text), "\n")
	return lines[len(lines)-1]
}

// TestBenchSaysWhenItCouldNotConnect checks the line bench/run.py runs a
// cell again on, and that a configuration error does not print it.
func TestBenchSaysWhenItCouldNotConnect(t *testing.T) {
	certFile, _ := writeTestCertificate(t)
	addr := closedAddr(t)
	for _, test := range []struct {
		addr, ca string
		want     bool
	}{
		{addr: addr, ca: certFile, want: true},
		{addr: addr, ca: certFile + ".missing", want: false},
		// Dial rejects an address without a port before it connects.
		{addr: "127.0.0.1", ca: certFile, want: false},
	} {
		args := []string{"bench", "--addr", test.addr, "--ca", test.ca, "--transport", "tcp", "--scenario", "unary", "--duration", "1", "--warmup", "0"}
		var stdout, stderr bytes.Buffer
		if code := run(args, strings.NewReader(""), &stdout, &stderr); code != 1 {
			t.Fatalf("run(%v) = %d, want 1 (stderr: %s)", args, code, stderr.String())
		}
		if got := strings.Contains(lastLine(stderr.String()), "could not connect"); got != test.want {
			t.Errorf("--addr %s --ca %s: last line %q says could not connect = %v, want %v", test.addr, test.ca, lastLine(stderr.String()), got, test.want)
		}
	}
}

func TestBenchCommandLineErrors(t *testing.T) {
	for _, args := range [][]string{
		{"bench"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "bogus"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unary", "--transport", "auto"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unary", "--concurrency", "0"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unary", "--duration", "0"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unary", "--metadata-size", "-1"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unary", "--metadata-scope", "stream"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unary", "--connections", "0"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unary", "--concurrency", "2", "--connections", "3"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unary", "--metadata-size", strconv.Itoa(benchMaxMetadataSize + 1)},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unary", "--payload", "bogus"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unary", "--slow-us", "-1"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unary", "--timeline-ms", "-1"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "burst-stream", "--pause", "-1"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "burst-stream", "--pause", "+Inf"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "burst-stream", "--pause", "1e10"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "burst-stream", "--pause", "86401"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "burst-stream", "--compression", "dictionary", "--dictionary", "d"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unary", "--compression", "gzip"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "server-stream", "--compression", "stream"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "server-stream", "--compression", "dictionary", "--dictionary", "d"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unreliable-client-stream", "--compression", "stream"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unreliable-paced", "--compression", "dictionary", "--dictionary", "d"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unreliable-paced", "--rate", "0"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "bidi", "--compression", "dictionary"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "bidi", "--dictionary", "d"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "validation-unary", "--validation", "bogus"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unary", "--validation", "cel"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "validation-client-stream", "--compression", "stream"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "validation-unary", "--client-validation", "bogus"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "unary", "--client-validation", "on"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "live", "--client-validation", "on"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "live", "--payload", "records"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "live-droppable", "--compression", "stream"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "live", "--compression", "dictionary", "--dictionary", "d"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "live", "--rate", "0"},
		{"bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem", "--scenario", "live-droppable", "--size", strconv.Itoa(liveMaxSize + 1)},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(args, strings.NewReader(""), &stdout, &stderr); code != 2 {
			t.Errorf("run(%v) = %d, want usage error 2", args, code)
		}
	}
}

// padRecorder is an Echo server that records the bench-pad metadata of every
// call it handles. Only Unary and Bidi are implemented.
type padRecorder struct {
	interoppb.EchoServer
	pads chan []byte
}

func (r padRecorder) record(ctx context.Context) {
	r.pads <- trevrpc.RequestMetadataFromContext(ctx)[benchPadKey]
}

func (r padRecorder) Unary(ctx context.Context, request *interoppb.EchoRequest) (*interoppb.EchoResponse, error) {
	r.record(ctx)
	return &interoppb.EchoResponse{Message: request.Message}, nil
}

func (r padRecorder) Bidi(ctx context.Context, requests trevrpc.MessageStream[*interoppb.EchoRequest]) (trevrpc.MessageStream[*interoppb.EchoResponse], error) {
	r.record(ctx)
	return &echoOnce{requests: requests}, nil
}

// echoOnce echoes the first request and then ends the stream.
type echoOnce struct {
	requests trevrpc.MessageStream[*interoppb.EchoRequest]
	done     bool
}

func (s *echoOnce) Recv() (*interoppb.EchoResponse, error) {
	if s.done {
		return nil, io.EOF
	}
	request, err := s.requests.Recv()
	if err != nil {
		return nil, err
	}
	s.done = true
	return &interoppb.EchoResponse{Message: request.Message}, nil
}

func (s *echoOnce) Close() error { return s.requests.Close() }

// TestBenchMetadataSizeAddsOnePadEntryToEveryCall checks what the smoke test
// cannot: that the server receives exactly one bench-pad entry of the asked
// size, and none when the size is 0.
func TestBenchMetadataSizeAddsOnePadEntryToEveryCall(t *testing.T) {
	certFile, keyFile := writeTestCertificate(t)
	certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	recorder := padRecorder{pads: make(chan []byte, 8)}
	server := trevrpc.NewServer()
	interoppb.RegisterEchoServer(server, recorder)
	listener, err := trevrpc.Listen("127.0.0.1:0", server, trevrpc.ListenOptions{TLSConfig: &tls.Config{Certificates: []tls.Certificate{certificate}}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() { defer close(served); _ = listener.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-served
		_ = listener.Close()
	})

	for _, size := range []int{0, 1, 4096} {
		config := benchConfig{
			connectionConfig: connectionConfig{addr: listener.Addr().String(), caFile: certFile, serverName: "localhost", transport: "quic"},
			metadata:         size,
		}
		channel, err := config.dial(ctx, trevrpc.DialOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer closeQuietly(channel)
		clients := benchClients{echo: interoppb.NewEchoClient(channel), unreliable: interoppb.NewUnreliableEchoClient(channel)}
		for _, scenario := range []string{"unary", "bidi"} {
			operation := benchScenarios[scenario](clients, config, newBenchPayload("repeat", config.size, 0)).(operationLoop).operation
			if _, err := operation.run(ctx, newBenchMoments(new(benchWorker), time.Now)); err != nil {
				t.Fatalf("%s with metadata size %d: %v", scenario, size, err)
			}
			operation.close()
			select {
			case pad := <-recorder.pads:
				if size == 0 && pad != nil {
					t.Errorf("%s sent %d bytes of %s, want no metadata", scenario, len(pad), benchPadKey)
				}
				if size > 0 && !bytes.Equal(pad, bytes.Repeat([]byte{'x'}, size)) {
					t.Errorf("%s sent %d bytes of %s, want %d 'x' bytes", scenario, len(pad), benchPadKey, size)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("%s with metadata size %d did not reach the server", scenario, size)
			}
		}
	}
}

// TestWireBytesAreDividedByTheMessagesOfTheSampledInterval divides a sample's
// bytes by the messages delivered between its two instants, not by the
// window's msgs: the sampler wakes late on a busy machine, so the two cover
// different intervals.
func TestWireBytesAreDividedByTheMessagesOfTheSampledInterval(t *testing.T) {
	got := wireSample{bytes: 1000, delivered: 4}.perMessage(10)
	if got == nil || *got != 250 {
		t.Fatalf("wire bytes per message = %v, want 250", got)
	}
	// A sampler starved past the window saw no message: the window's count is
	// the only one.
	if got := (wireSample{bytes: 1000}).perMessage(10); got == nil || *got != 100 {
		t.Fatalf("wire bytes per message with no message sampled = %v, want 100", got)
	}
	if got := (wireSample{bytes: 1000}).perMessage(0); got != nil {
		t.Fatalf("wire bytes per message with no message at all = %v, want none", *got)
	}
}

// stoppingOperation delivers one message on its first run and cancels the
// loop's context, so its next run fails and the loop returns.
type stoppingOperation struct {
	stop context.CancelFunc
	runs *int
}

func (o stoppingOperation) run(ctx context.Context, _ *benchMoments) (int, error) {
	if *o.runs++; *o.runs == 1 {
		o.stop()
		return 1, nil
	}
	return 0, ctx.Err()
}
func (stoppingOperation) close() {}

// TestOperationsCountDeliveredMessagesOutsideTheWindow runs an operation
// before the window starts: it is not measured, but counts as delivered,
// which is what the wire sampling reads at its instants.
func TestOperationsCountDeliveredMessagesOutsideTheWindow(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	var w benchWorker
	var runs int
	start := time.Now().Add(time.Hour)
	operationLoop{operation: stoppingOperation{stop: cancel, runs: &runs}}.work(ctx, &w, start, start.Add(time.Hour))
	if w.messages != 0 {
		t.Fatalf("measured messages = %d, want 0 before the window", w.messages)
	}
	if got := w.delivered.Load(); got != 1 {
		t.Fatalf("delivered messages = %d, want the first operation's 1", got)
	}
}

// TestWireSamplerTakesWhatChangedBetweenTheBoundaries samples a connection and
// workers that already carried bytes and messages before the window, and has
// a worker see the start pass before the late main goroutine does: the sample
// holds only what changed between the first observation of each boundary.
func TestWireSamplerTakesWhatChangedBetweenTheBoundaries(t *testing.T) {
	start := time.Now()
	end := start.Add(time.Second)
	wire := new(wireCounter)
	workers := make([]benchWorker, 2)
	sampler := &wireSampler{wire: wire, workers: workers, start: start, end: end}
	wire.sent.Store(500)
	workers[0].delivered.Add(7)

	sampler.observe(start.Add(-time.Millisecond))
	wire.sent.Store(600)
	sampler.observe(start)
	wire.sent.Store(900)
	workers[1].delivered.Add(3)
	sampler.observe(start.Add(time.Millisecond))
	sampler.observe(end)
	wire.sent.Store(1000)
	workers[1].delivered.Add(1)
	sampler.observe(end.Add(time.Millisecond))

	got := sampler.sample()
	if got.bytes != 300 || got.delivered != 3 {
		t.Fatalf("sample = %d bytes and %d messages, want 300 and 3", got.bytes, got.delivered)
	}
}

// TestBenchTimelineCountsMessagesInTheBucketOfTheirInstant checks the buckets
// of a 250 ms window cut into 100 ms intervals: three, the last one short, and
// an instant before the window or at or after its end counts nowhere.
func TestBenchTimelineCountsMessagesInTheBucketOfTheirInstant(t *testing.T) {
	start := time.Now()
	end := start.Add(250 * time.Millisecond)
	timeline := newBenchTimeline(start, end, 100*time.Millisecond)
	timeline.add(start.Add(-time.Nanosecond), 7)
	timeline.add(start, 1)
	timeline.add(start.Add(99*time.Millisecond), 2)
	timeline.add(start.Add(100*time.Millisecond), 4)
	timeline.add(start.Add(249*time.Millisecond), 8)
	timeline.add(end, 16)
	timeline.add(end.Add(time.Second), 32)
	if want := []uint64{3, 4, 8}; !slices.Equal(timeline.msgs, want) {
		t.Fatalf("buckets = %v, want %v", timeline.msgs, want)
	}
	(*benchTimeline)(nil).add(start, 1) // a nil timeline counts nothing

	for _, test := range []struct {
		window, bucket time.Duration
		want           int
	}{
		{300 * time.Millisecond, 100 * time.Millisecond, 3},
		{300*time.Millisecond + 3, 100 * time.Millisecond, 3},
		{300*time.Millisecond - 3, 100 * time.Millisecond, 3},
		{301 * time.Millisecond, 100 * time.Millisecond, 4},
		{50 * time.Millisecond, time.Second, 1},
	} {
		if got := len(newBenchTimeline(start, start.Add(test.window), test.bucket).msgs); got != test.want {
			t.Errorf("%s window in %s buckets: %d buckets, want %d", test.window, test.bucket, got, test.want)
		}
	}
}

// TestOperationLoopCountsSlowOperationsAndTimelineMessages runs an operation
// loop whose every run takes at least 20 ms. Its assertions hold however late
// the goroutines run: every operation that ends in the window is measured and
// is in the timeline.
func TestOperationLoopCountsSlowOperationsAndTimelineMessages(t *testing.T) {
	const window = 300 * time.Millisecond
	for _, test := range []struct {
		name     string
		slowAt   time.Duration
		wantSlow func(ops int) int
	}{
		{"every operation is slow", time.Microsecond, func(ops int) int { return ops }},
		{"no operation is slow", time.Hour, func(int) int { return 0 }},
		{"off", 0, func(int) int { return 0 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			start := time.Now().Add(10 * time.Millisecond)
			end := start.Add(window)
			w := benchWorker{slowAfter: test.slowAt, timeline: newBenchTimeline(start, end, 100*time.Millisecond)}
			operationLoop{operation: scriptedOperation{benchOperation: stoppingOperation{}, delay: 20 * time.Millisecond}}.work(t.Context(), &w, start, end)
			if len(w.latencies) == 0 {
				t.Fatal("no operation was measured")
			}
			if want := uint64(test.wantSlow(len(w.latencies))); w.slow != want {
				t.Errorf("slow = %d of %d operations, want %d", w.slow, len(w.latencies), want)
			}
			var total uint64
			for _, count := range w.timeline.msgs {
				total += count
			}
			if total != w.messages {
				t.Errorf("timeline %v holds %d messages, want the %d measured", w.timeline.msgs, total, w.messages)
			}
			if len(w.timeline.msgs) != 3 {
				t.Errorf("timeline has %d buckets, want 3", len(w.timeline.msgs))
			}
		})
	}
}

// echoReplies is a Bidi call that answers with echoes of the messages in
// order, then ends.
type echoReplies struct {
	trevrpc.BidirectionalStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse]
	messages []string
}

func (c *echoReplies) Recv() (*interoppb.EchoResponse, error) {
	if len(c.messages) == 0 {
		return nil, io.EOF
	}
	message := c.messages[0]
	c.messages = c.messages[1:]
	return &interoppb.EchoResponse{Message: message}, nil
}

// TestReceivePacedCountsOnlyEchoesInTimeInTheTimeline has a message echoed in
// time and one echoed past the deadline: only the first is delivered, and
// counts in the timeline, in the bucket of its arrival.
func TestReceivePacedCountsOnlyEchoesInTimeInTheTimeline(t *testing.T) {
	now := time.Now()
	// Message 0 was sent a moment ago, message 1 a second ago, past pacedDeadline.
	schedule := pacedSchedule{
		base:      now.Add(-time.Second),
		sent:      make([]atomic.Int64, 2),
		rtts:      []time.Duration{-1, -1},
		delivered: new(atomic.Uint64),
		timeline:  newBenchTimeline(now.Add(-time.Minute), now.Add(time.Minute), time.Minute),
	}
	schedule.sent[0].Store(int64(time.Second-10*time.Millisecond) + 1)
	schedule.sent[1].Store(1)
	call := &echoReplies{messages: []string{pacedMessage(0, "xxxx"), pacedMessage(1, "xxxx")}}
	if err := receivePaced(call, &schedule); err != nil {
		t.Fatal(err)
	}
	if got := schedule.delivered.Load(); got != 1 {
		t.Fatalf("delivered = %d, want only the echo in time", got)
	}
	// The window is [now-1min, now+1min): the echo arrived after now.
	if want := []uint64{0, 1}; !slices.Equal(schedule.timeline.msgs, want) {
		t.Fatalf("timeline = %v, want %v", schedule.timeline.msgs, want)
	}
}

// TestBenchReportsSlowAndTimelineOnlyWhenAsked runs unary and paced benches
// with and without --slow-us and --timeline-ms.
func TestBenchReportsSlowAndTimelineOnlyWhenAsked(t *testing.T) {
	certFile, ports := startBenchServer(t)
	for _, scenario := range []string{"unary", "paced"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			args := []string{
				"bench",
				"--addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.Native)),
				"--ca", certFile,
				"--scenario", scenario,
				"--rate", "500",
				"--concurrency", "2",
				"--duration", "0.22",
				"--warmup", "0.05",
			}
			var off map[string]json.RawMessage
			if err := json.Unmarshal([]byte(benchLine(t, args...)), &off); err != nil {
				t.Fatal(err)
			}
			for _, field := range []string{"slow", "timeline"} {
				if _, ok := off[field]; ok {
					t.Errorf("result has %q without its flag", field)
				}
			}

			before := time.Now()
			var on struct {
				Ops, Msgs uint64
				Slow      *uint64
				Timeline  *struct {
					StartUnixUS int64    `json:"start_unix_us"`
					BucketMS    int      `json:"bucket_ms"`
					Msgs        []uint64 `json:"msgs"`
				}
			}
			if err := json.Unmarshal([]byte(benchLine(t, append(args, "--slow-us", "1", "--timeline-ms", "50")...)), &on); err != nil {
				t.Fatal(err)
			}
			// Every call or round trip takes more than a microsecond.
			if on.Slow == nil || *on.Slow != on.Ops {
				t.Errorf("slow = %v, want all %d operations", on.Slow, on.Ops)
			}
			if on.Timeline == nil {
				t.Fatal("result has no timeline")
			}
			if on.Timeline.BucketMS != 50 || len(on.Timeline.Msgs) != 5 {
				t.Errorf("timeline = %d ms buckets, %d of them, want 50 ms and ceil(220/50) = 5", on.Timeline.BucketMS, len(on.Timeline.Msgs))
			}
			if got := time.UnixMicro(on.Timeline.StartUnixUS); got.Before(before) || got.After(time.Now().Add(time.Second)) {
				t.Errorf("timeline starts at %s, want between %s and a second after the run", got, before)
			}
			var total uint64
			for _, count := range on.Timeline.Msgs {
				total += count
			}
			if total == 0 {
				t.Errorf("timeline %v is empty, want the messages delivered", on.Timeline.Msgs)
			}
			if scenario == "unary" && total != on.Msgs {
				t.Errorf("timeline holds %d messages, want the %d measured", total, on.Msgs)
			}

			var none struct{ Slow *uint64 }
			if err := json.Unmarshal([]byte(benchLine(t, append(args, "--slow-us", "3600000000")...)), &none); err != nil {
				t.Fatal(err)
			}
			if none.Slow == nil || *none.Slow != 0 {
				t.Errorf("slow = %v with an hour's limit, want 0 present", none.Slow)
			}
		})
	}
}

// fakeBenchClock is a clock that moves only when an operation under test
// moves it, all on the loop's goroutine.
type fakeBenchClock struct{ at time.Time }

func newFakeBenchClock() *fakeBenchClock { return &fakeBenchClock{at: time.Unix(1000, 0)} }

func (c *fakeBenchClock) now() time.Time { return c.at }

// in returns the instant d after the clock started.
func (c *fakeBenchClock) in(d time.Duration) time.Time { return time.Unix(1000, 0).Add(d) }

// timedStep is one run of a timedOperation: it takes delay, then fails or
// carries two messages.
type timedStep struct {
	delay time.Duration
	ok    bool
}

// timedOperation runs its script on a fake clock, then takes ten seconds a
// run.
type timedOperation struct {
	clock  *fakeBenchClock
	script []timedStep
	closed bool
}

func (o *timedOperation) run(context.Context, *benchMoments) (int, error) {
	step := timedStep{10 * time.Second, true}
	if len(o.script) > 0 {
		step, o.script = o.script[0], o.script[1:]
	}
	o.clock.at = o.clock.at.Add(step.delay)
	if !step.ok {
		return 0, errors.New("scripted failure")
	}
	return 2, nil
}

func (o *timedOperation) close() { o.closed = true }

// streamedOperation moves count messages one by one, step apart on a fake
// clock, then fails or succeeds as its script says, succeeding once it is
// done.
type streamedOperation struct {
	clock  *fakeBenchClock
	count  int
	step   time.Duration
	script []bool
}

func (o *streamedOperation) run(_ context.Context, moments *benchMoments) (int, error) {
	ok := true
	if len(o.script) > 0 {
		ok, o.script = o.script[0], o.script[1:]
	}
	for range o.count {
		o.clock.at = o.clock.at.Add(o.step)
		moments.moved()
	}
	if !ok {
		return 0, errors.New("scripted failure")
	}
	return o.count, nil
}

func (*streamedOperation) close() {}

// TestOperationLoopCountsTheOperationsThatFinishInsideTheWindow has, in the
// window [50 ms, 250 ms), one operation that straddles its start, two that
// finish inside it around a failure, and one that straddles its end: they
// finish at 100, 130, 150, 200 and 400 ms.
func TestOperationLoopCountsTheOperationsThatFinishInsideTheWindow(t *testing.T) {
	clock := newFakeBenchClock()
	operation := &timedOperation{clock: clock, script: []timedStep{
		{100 * time.Millisecond, true},
		{30 * time.Millisecond, true},
		{20 * time.Millisecond, false},
		{50 * time.Millisecond, true},
		{200 * time.Millisecond, true},
	}}
	start, end := clock.in(50*time.Millisecond), clock.in(250*time.Millisecond)
	w := benchWorker{timeline: newBenchTimeline(start, end, 100*time.Millisecond)}
	operationLoop{operation: operation, now: clock.now}.work(t.Context(), &w, start, end)

	if want := []time.Duration{100 * time.Millisecond, 30 * time.Millisecond, 50 * time.Millisecond}; !slices.Equal(w.latencies, want) {
		t.Errorf("latencies = %v, want %v", w.latencies, want)
	}
	if w.messages != 6 || w.errors != 1 || w.delivered.Load() != 8 {
		t.Errorf("messages, errors, delivered = %d, %d, %d, want 6, 1, 8", w.messages, w.errors, w.delivered.Load())
	}
	// The first three finish in the first 100 ms bucket and the fourth in the
	// second; the last ends after the window.
	if want := []uint64{4, 2}; !slices.Equal(w.timeline.msgs, want) {
		t.Errorf("timeline = %v, want %v", w.timeline.msgs, want)
	}
	if !operation.closed {
		t.Error("the operation was not closed")
	}
}

// TestOperationLoopCountsTheMessagesOfOperationsLongerThanTheWindow has each
// operation move 100 messages over a second, more than the window [255 ms,
// 555 ms) holds, so none finishes inside it, but the 30 messages that move
// inside it count, and the result has no latencies.
func TestOperationLoopCountsTheMessagesOfOperationsLongerThanTheWindow(t *testing.T) {
	clock := newFakeBenchClock()
	start, end := clock.in(255*time.Millisecond), clock.in(555*time.Millisecond)
	workers := make([]benchWorker, 1)
	w := &workers[0]
	w.timeline = newBenchTimeline(start, end, 100*time.Millisecond)
	operationLoop{operation: &streamedOperation{clock: clock, count: 100, step: 10 * time.Millisecond}, now: clock.now}.work(t.Context(), w, start, end)

	if len(w.latencies) != 0 || w.messages != 30 || w.delivered.Load() != 100 {
		t.Errorf("latencies, messages, delivered = %v, %d, %d, want none, 30, 100", w.latencies, w.messages, w.delivered.Load())
	}
	if want := []uint64{10, 10, 10}; !slices.Equal(w.timeline.msgs, want) {
		t.Errorf("timeline = %v, want %v", w.timeline.msgs, want)
	}

	result, err := summarize(benchConfig{scenario: "server-stream", size: 64}, trevrpc.TransportQUIC, end.Sub(start), workers)
	if err != nil {
		t.Fatal(err)
	}
	if result.Ops != 0 || result.Msgs != 30 || result.MsgsPerSec != 100 {
		t.Errorf("ops, msgs, msgs/s = %d, %d, %g, want 0, 30, 100", result.Ops, result.Msgs, result.MsgsPerSec)
	}
	line, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(line, []byte("latency_us")) {
		t.Errorf("result %s has latency_us, want none without a finished operation", line)
	}
}

// TestOperationLoopCountsNoMessageOfAFailedOperation has the first operation
// move its 10 messages inside the window [0, 210 ms) and fail, and the second
// move 10 more and succeed, 200 ms in; the third moves its first after the
// window.
func TestOperationLoopCountsNoMessageOfAFailedOperation(t *testing.T) {
	clock := newFakeBenchClock()
	start, end := clock.in(0), clock.in(210*time.Millisecond)
	var w benchWorker
	operationLoop{operation: &streamedOperation{clock: clock, count: 10, step: 10 * time.Millisecond, script: []bool{false, true}}, now: clock.now}.work(t.Context(), &w, start, end)

	if w.errors != 1 || w.messages != 10 || !slices.Equal(w.latencies, []time.Duration{100 * time.Millisecond}) {
		t.Errorf("errors, messages, latencies = %d, %d, %v, want 1, 10, [100ms]", w.errors, w.messages, w.latencies)
	}
}

// fakeBurstBidi is a Bidi call that answers each request with its count
// echoes, step apart on a fake clock, numbered by the requests of the call. A
// call with fail set fails the burst of request number failRequest after its
// first echo.
type fakeBurstBidi struct {
	trevrpc.BidirectionalStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse]
	clock       *fakeBenchClock
	step        time.Duration
	fail        bool
	failRequest uint32
	requests    uint32
	pending     []*interoppb.EchoResponse
	closed      bool
}

func (c *fakeBurstBidi) Send(request *interoppb.EchoRequest) error {
	for range request.Count {
		c.pending = append(c.pending, &interoppb.EchoResponse{Message: request.Message, Index: c.requests})
	}
	c.requests++
	return nil
}

func (c *fakeBurstBidi) Recv() (*interoppb.EchoResponse, error) {
	if len(c.pending) == 0 {
		return nil, io.EOF
	}
	c.clock.at = c.clock.at.Add(c.step)
	response := c.pending[0]
	if c.fail && response.Index == c.failRequest && len(c.pending) < 4 {
		return nil, errors.New("scripted failure")
	}
	c.pending = c.pending[1:]
	return response, nil
}

func (c *fakeBurstBidi) CloseSend() error { return nil }

func (c *fakeBurstBidi) Close() error {
	c.closed = true
	return nil
}

// TestBurstWorkloadCountsOnlyTheTimeInBursts runs bursts of 4 echoes 10 ms
// apart with 100 ms pauses over the window [150 ms, 450 ms). The first burst,
// at 0 to 40 ms, is before the window; the second, at 140 to 180 ms,
// straddles its start; the third fails at 300 ms, in place of its second
// echo, and after the backoff and the pause the fourth runs on a new stream at
// 401 to 441 ms; the fifth would start after the window.
func TestBurstWorkloadCountsOnlyTheTimeInBursts(t *testing.T) {
	clock := newFakeBenchClock()
	start, end := clock.in(150*time.Millisecond), clock.in(450*time.Millisecond)
	var calls []*fakeBurstBidi
	workload := &burstWorkload{
		open: func(context.Context, ...trevrpc.CallOption) (trevrpc.BidirectionalStreamingCall[*interoppb.EchoRequest, *interoppb.EchoResponse], error) {
			// The first stream fails its third burst.
			call := &fakeBurstBidi{clock: clock, step: 10 * time.Millisecond, fail: len(calls) == 0, failRequest: 2}
			calls = append(calls, call)
			return call, nil
		},
		payload: newBenchPayload("repeat", 64, 0),
		count:   4,
		pause:   100 * time.Millisecond,
		now:     clock.now,
		sleep: func(_ context.Context, until time.Time) error {
			clock.at = until
			return nil
		},
	}
	workers := make([]benchWorker, 1)
	w := &workers[0]
	w.timeline = newBenchTimeline(start, end, 100*time.Millisecond)
	workload.work(t.Context(), w, start, end)

	if len(calls) != 2 || !calls[0].closed || !calls[1].closed {
		t.Fatalf("opened %d streams, want 2, each closed", len(calls))
	}
	echoes := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 30 * time.Millisecond, 40 * time.Millisecond}
	if want := slices.Concat(echoes, echoes); !slices.Equal(w.latencies, want) {
		t.Errorf("latencies = %v, want %v", w.latencies, want)
	}
	if w.operations != 2 || w.errors != 1 || w.messages != 8 || w.busy != 70*time.Millisecond {
		t.Errorf("operations, errors, messages, busy = %d, %d, %d, %v, want 2, 1, 8, 70ms", w.operations, w.errors, w.messages, w.busy)
	}
	// Every echo but the failed burst's counts as delivered, in the window or
	// not, and the timeline counts those of the window by their arrival.
	if want := []uint64{4, 0, 4}; w.delivered.Load() != 13 || !slices.Equal(w.timeline.msgs, want) {
		t.Errorf("delivered, timeline = %d, %v, want 13, %v", w.delivered.Load(), w.timeline.msgs, want)
	}

	result, err := summarize(benchConfig{scenario: "burst-stream", size: 64, concurrency: 1, pause: 0.1}, trevrpc.TransportQUIC, end.Sub(start), workers)
	if err != nil {
		t.Fatal(err)
	}
	if result.Ops != 2 || result.Msgs != 8 || math.Abs(result.MsgsPerSec-8/0.07) > 1e-9 || math.Abs(result.OpsPerSec-2/0.3) > 1e-9 {
		t.Errorf("ops, msgs, msgs/s, ops/s = %d, %d, %g, %g, want 2, 8, %g, %g", result.Ops, result.Msgs, result.MsgsPerSec, result.OpsPerSec, 8/0.07, 2/0.3)
	}
	if result.PauseS == nil || *result.PauseS != 0.1 || result.BusyS == nil || math.Abs(*result.BusyS-0.07) > 1e-9 {
		t.Errorf("pause_s, busy_s = %v, %v, want 0.1, 0.07", result.PauseS, result.BusyS)
	}
}

// TestStreamingOperationsNoteWhenEachMessageMoved runs a server-stream and a
// client-stream operation against the test server: each notes one moment per
// message, in order.
func TestStreamingOperationsNoteWhenEachMessageMoved(t *testing.T) {
	certFile, ports := startBenchServer(t)
	config := benchConfig{connectionConfig: connectionConfig{addr: net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.Native)), caFile: certFile, serverName: "localhost", transport: "quic"}}
	channel, err := config.dial(t.Context(), trevrpc.DialOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer closeQuietly(channel)
	echo := interoppb.NewEchoClient(channel)
	for name, operation := range map[string]benchOperation{
		"server-stream": &serverStreamOperation{client: echo, payload: newBenchPayload("repeat", 8, 0), count: 3},
		"client-stream": &clientStreamOperation[*interoppb.EchoRequest]{open: echo.ClientStream, request: newEchoRequest, payload: newBenchPayload("repeat", 8, 0), count: 3},
	} {
		t.Run(name, func(t *testing.T) {
			var w benchWorker
			moments := newBenchMoments(&w, time.Now)
			messages, err := operation.run(t.Context(), moments)
			if err != nil {
				t.Fatal(err)
			}
			if messages != 3 || len(moments.times) != 3 || w.delivered.Load() != 3 {
				t.Fatalf("messages, moments, delivered = %d, %d, %d, want 3 each", messages, len(moments.times), w.delivered.Load())
			}
			if !slices.IsSortedFunc(moments.times, time.Time.Compare) {
				t.Errorf("moments %v are out of order", moments.times)
			}
		})
	}
}

// TestConnectedTransportIsThePinnedOneOnEveryChannel checks the transport a
// bench reports and refuses to run on: every channel must be on the one
// --transport pins, and a channel that is reconnecting counts as a failed
// connect, which run.py retries.
func TestConnectedTransportIsThePinnedOneOnEveryChannel(t *testing.T) {
	tests := []struct {
		pinned  string
		kinds   []trevrpc.TransportKind
		want    trevrpc.TransportKind
		failure string
	}{
		{"quic", []trevrpc.TransportKind{trevrpc.TransportQUIC, trevrpc.TransportQUIC}, trevrpc.TransportQUIC, ""},
		{"tcp", []trevrpc.TransportKind{trevrpc.TransportQMux}, trevrpc.TransportQMux, ""},
		{"quic", []trevrpc.TransportKind{trevrpc.TransportQUIC, ""}, "", "could not connect"},
		{"quic", []trevrpc.TransportKind{trevrpc.TransportQUIC, trevrpc.TransportQMux}, "", "--transport quic connected over qmux"},
		{"tcp", []trevrpc.TransportKind{trevrpc.TransportQUIC}, "", "--transport tcp connected over quic"},
	}
	for _, test := range tests {
		got, err := connectedTransport(test.pinned, test.kinds)
		if test.failure == "" {
			if err != nil || got != test.want {
				t.Errorf("connectedTransport(%q, %q) = %q, %v, want %q", test.pinned, test.kinds, got, err, test.want)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), test.failure) {
			t.Errorf("connectedTransport(%q, %q) = %q, %v, want an error with %q", test.pinned, test.kinds, got, err, test.failure)
		}
	}
}
