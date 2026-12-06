package main

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net"
	"slices"
	"strconv"
	"testing"
	"time"

	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
	"trev.zip/llc/trevrpc/trevrpc-go/cmd/trevrpc-interop/interoppb"
)

// liveEpoch is the instant the schedule tests start their calls and windows at.
var liveEpoch = time.Unix(1000, 0)

// liveClock is a wall clock that moves only when a test moves it.
type liveClock struct{ at time.Time }

func (c *liveClock) now() time.Time { return c.at }

// newTestLiveFrames returns the frames of a call that started at liveEpoch, on
// a clock the test moves. Waiting moves the clock to the instant waited for and
// notes it in waits. events collects the superseding in order with the frames:
// "supersede" before each frame, if supersede is set.
func newTestLiveFrames(ctx context.Context, rate float64, size uint32, supersede bool) (frames *liveFrames, clock *liveClock, waits *[]time.Time, events *[]string) {
	clock = &liveClock{at: liveEpoch}
	waits = new([]time.Time)
	events = new([]string)
	frames, err := newLiveFrames(ctx, &interoppb.LiveRequest{Size: size, Rate: rate}, nil)
	if err != nil {
		panic(err)
	}
	frames.start = liveEpoch
	frames.now = clock.now
	frames.wait = func(_ context.Context, until time.Time) error {
		*waits = append(*waits, until)
		clock.at = until
		return nil
	}
	if supersede {
		frames.supersede = func() error {
			*events = append(*events, "supersede")
			return nil
		}
	}
	return frames, clock, waits, events
}

// TestLiveFramesAreDueOnTheScheduleAndSupersedeBeforeEach checks frame i of a
// call at 100 frames per second: due 10 ms times i after its start, sent after
// waiting for that time, with the payload size asked for, and each preceded by
// the superseding when the method asks for it.
func TestLiveFramesAreDueOnTheScheduleAndSupersedeBeforeEach(t *testing.T) {
	for _, supersede := range []bool{false, true} {
		frames, _, waits, events := newTestLiveFrames(t.Context(), 100, 7, supersede)
		for index := range uint64(3) {
			frame, err := frames.Recv()
			if err != nil {
				t.Fatal(err)
			}
			*events = append(*events, "frame "+strconv.FormatUint(frame.Index, 10))
			if want := liveEpoch.Add(time.Duration(index) * 10 * time.Millisecond).UnixMicro(); frame.Index != index || frame.DueUnixUs != want || len(frame.Payload) != 7 {
				t.Errorf("supersede %v: frame = {%d, %d, %d bytes}, want {%d, %d, 7 bytes}", supersede, frame.Index, frame.DueUnixUs, len(frame.Payload), index, want)
			}
		}
		// Frame 0 is due at the start: it waits for nothing.
		wantWaits := []time.Time{liveEpoch.Add(10 * time.Millisecond), liveEpoch.Add(20 * time.Millisecond)}
		if !slices.EqualFunc(*waits, wantWaits, time.Time.Equal) {
			t.Errorf("supersede %v: waited until %v, want %v", supersede, *waits, wantWaits)
		}
		wantEvents := []string{"frame 0", "frame 1", "frame 2"}
		if supersede {
			wantEvents = []string{"supersede", "frame 0", "supersede", "frame 1", "supersede", "frame 2"}
		}
		if !slices.Equal(*events, wantEvents) {
			t.Errorf("supersede %v: events = %v, want %v", supersede, *events, wantEvents)
		}
	}
}

// TestLiveFramesBehindScheduleSendWhatTheyOweAtOnce moves the clock past three
// frames' due times and checks that they come without waiting, in order, each
// with its own due time, and that the next one waits again.
func TestLiveFramesBehindScheduleSendWhatTheyOweAtOnce(t *testing.T) {
	frames, clock, waits, _ := newTestLiveFrames(t.Context(), 100, 1, true)
	clock.at = liveEpoch.Add(25 * time.Millisecond)

	for index := range uint64(3) {
		frame, err := frames.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if want := liveEpoch.Add(time.Duration(index) * 10 * time.Millisecond).UnixMicro(); frame.Index != index || frame.DueUnixUs != want {
			t.Errorf("frame = {%d, %d}, want {%d, %d}", frame.Index, frame.DueUnixUs, index, want)
		}
	}
	if len(*waits) != 0 {
		t.Errorf("waited until %v for frames that were due", *waits)
	}
	if _, err := frames.Recv(); err != nil {
		t.Fatal(err)
	}
	if want := []time.Time{liveEpoch.Add(30 * time.Millisecond)}; !slices.EqualFunc(*waits, want, time.Time.Equal) {
		t.Errorf("waited until %v, want %v", *waits, want)
	}
}

// TestLiveFramesEndOnlyWithTheCallsContext checks that a call whose context
// ended, as when the client cancels, gets no further frame and that its error is
// the context's, which the runtime ends the call with as the cancellation says.
func TestLiveFramesEndOnlyWithTheCallsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	frames, _, _, _ := newTestLiveFrames(ctx, 100, 1, false)
	if _, err := frames.Recv(); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := frames.Recv(); !errors.Is(err, context.Canceled) {
		t.Errorf("Recv after cancel = %v, want context.Canceled", err)
	}

	// A wait that the context interrupts fails the same way.
	waiting, _, _, _ := newTestLiveFrames(t.Context(), 100, 1, false)
	waiting.wait = func(context.Context, time.Time) error { return context.Canceled }
	if _, err := waiting.Recv(); err != nil {
		t.Fatal(err)
	}
	if _, err := waiting.Recv(); !errors.Is(err, context.Canceled) {
		t.Errorf("Recv interrupted while waiting = %v, want context.Canceled", err)
	}
}

func TestLiveBenchRefusesRequestsItCannotSchedule(t *testing.T) {
	for _, request := range []*interoppb.LiveRequest{
		{Size: 1, Rate: 0},
		{Size: 1, Rate: -1},
		{Size: 1, Rate: math.NaN()},
		{Size: 1, Rate: math.Inf(1)},
		{Size: 1, Rate: liveMaxRate * 2},
		{Size: liveMaxSize + 1, Rate: 60},
	} {
		for _, method := range []func(context.Context, *interoppb.LiveRequest) (trevrpc.MessageStream[*interoppb.Frame], error){liveBenchServer{}.Frames, liveBenchServer{}.DroppableFrames} {
			stream, err := method(t.Context(), request)
			if status, ok := errors.AsType[*trevrpc.Status](err); !ok || status.Code != trevrpc.CodeInvalidArgument || stream != nil {
				t.Errorf("request %v: stream, error = %v, %v, want an InvalidArgument status and no stream", request, stream, err)
			}
		}
	}
}

// liveFrameAt is a frame that was due at liveEpoch plus due.
func liveFrameAt(index uint64, due time.Duration) *interoppb.Frame {
	return &interoppb.Frame{Index: index, DueUnixUs: liveEpoch.Add(due).UnixMicro(), Payload: make([]byte, 4)}
}

// liveArrivalAt is the arrival of a frame that was due at liveEpoch plus due,
// at liveEpoch plus at.
func liveArrivalAt(call int, index uint64, due, at time.Duration) liveArrival {
	return liveArrival{at: liveEpoch.Add(at).UnixNano(), due: liveEpoch.Add(due).UnixMicro(), index: index, call: call}
}

// TestLiveStalenessIsTheAgeOfTheNewestFrameAtEveryMillisecond works out the
// samples of a 10 ms window by hand. Nothing has arrived at 0 and 1 ms, so
// they give none. A frame due 5 ms before the window arrives at 2 ms: stale by
// 7 ms then, and by one more every millisecond. A frame due at 3 ms arrives at
// 6 ms, which leaves it 3 ms stale, and one due at 1 ms arrives at 8 ms but
// is older than the newest, so changes nothing. A frame that arrives at the
// end of the window is not in it.
func TestLiveStalenessIsTheAgeOfTheNewestFrameAtEveryMillisecond(t *testing.T) {
	ms := time.Millisecond
	arrivals := []liveArrival{
		liveArrivalAt(0, 0, -5*ms, 2*ms),
		liveArrivalAt(0, 1, 3*ms, 6*ms),
		liveArrivalAt(0, 2, 1*ms, 8*ms),
		liveArrivalAt(0, 3, 9*ms, 10*ms),
	}

	got := liveStaleness(arrivals, liveEpoch, liveEpoch.Add(10*ms))

	want := []time.Duration{7 * ms, 8 * ms, 9 * ms, 10 * ms, 3 * ms, 4 * ms, 5 * ms, 6 * ms}
	if !slices.Equal(got, want) {
		t.Errorf("staleness = %v, want %v", got, want)
	}
	if got := liveStaleness(nil, liveEpoch, liveEpoch.Add(10*ms)); len(got) != 0 {
		t.Errorf("staleness without frames = %v, want none", got)
	}
}

// TestLiveStalenessCarriesOverTheNewestFrameOfEarlierCalls checks that a frame
// of an earlier call, a warmup one, still gives the staleness at the start of
// the window, and that a later call's frames, whose indices start again, count
// by their due times.
func TestLiveStalenessCarriesOverTheNewestFrameOfEarlierCalls(t *testing.T) {
	ms := time.Millisecond
	arrivals := []liveArrival{
		liveArrivalAt(0, 40, -4*ms, -3*ms),
		liveArrivalAt(1, 0, 2*ms, 3*ms),
	}

	got := liveStaleness(arrivals, liveEpoch, liveEpoch.Add(5*ms))

	want := []time.Duration{4 * ms, 5 * ms, 6 * ms, 1 * ms, 2 * ms}
	if !slices.Equal(got, want) {
		t.Errorf("staleness = %v, want %v", got, want)
	}
}

// liveCallAt is a call that started at liveEpoch plus started and ended at
// liveEpoch plus ended, or ran until the worker cancelled it if ended is 0.
func liveCallAt(started, ended time.Duration) liveCall {
	call := liveCall{started: liveEpoch.Add(started).UnixMicro()}
	if ended != 0 {
		call.ended = liveEpoch.Add(ended).UnixMicro()
	}
	return call
}

// TestLiveLostCountsTheFramesDueInTheWindowThatHadNotArrived runs the window
// [0, 100 ms) at 100 frames per second. The first call started 20 ms before
// it and failed 45 ms into it, so its frames 2 to 6 are due in the window while
// it ran. It delivered 1, 2, 4, 5 and 12, so it lost 3 and 6. The second call
// started 50 ms into the window and ran to its end, so its frames 0 to 4 are
// due in it; it delivered 0 and 3 and lost 1, 2 and 4, the newest included. A
// third call, which started after the window, owes nothing.
func TestLiveLostCountsTheFramesDueInTheWindowThatHadNotArrived(t *testing.T) {
	ms := time.Millisecond
	first := func(index uint64) liveArrival {
		return liveArrivalAt(0, index, time.Duration(index)*10*ms-20*ms, time.Duration(index)*10*ms-10*ms)
	}
	second := func(index uint64) liveArrival {
		return liveArrivalAt(1, index, time.Duration(index)*10*ms+50*ms, time.Duration(index)*10*ms+55*ms)
	}
	arrivals := []liveArrival{
		first(1), first(2), first(4), first(5), first(12),
		second(0), second(3),
		liveArrivalAt(2, 0, 150*ms, 151*ms),
	}
	calls := []liveCall{liveCallAt(-20*ms, 45*ms), liveCallAt(50*ms, 0), liveCallAt(150*ms, 0)}

	got := liveLost(arrivals, calls, liveEpoch, liveEpoch.Add(100*ms), 100)

	if want := uint64(2 + 3); got != want {
		t.Errorf("lost = %d, want %d", got, want)
	}
}

// TestLiveLostCountsACallThatDeliveredNothingFromItsStart checks that a call
// that failed without a frame owes the frames due while it ran, counted from
// the time the client started it, and that no call owes none.
func TestLiveLostCountsACallThatDeliveredNothingFromItsStart(t *testing.T) {
	ms := time.Millisecond
	calls := []liveCall{liveCallAt(20*ms, 60*ms)}

	// Due at 20, 30, 40 and 50 ms, in the window and before the call failed.
	if got := liveLost(nil, calls, liveEpoch, liveEpoch.Add(100*ms), 100); got != 4 {
		t.Errorf("lost = %d, want 4", got)
	}
	if got := liveLost(nil, nil, liveEpoch, liveEpoch.Add(100*ms), 100); got != 0 {
		t.Errorf("lost without calls = %d, want 0", got)
	}
}

// scriptedLiveStream is a liveStream that follows a script: each Recv runs the
// next step.
type scriptedLiveStream struct {
	steps []func() (*interoppb.Frame, error)
}

func (s *scriptedLiveStream) Recv() (*interoppb.Frame, error) {
	step := s.steps[0]
	s.steps = s.steps[1:]
	return step()
}

func (*scriptedLiveStream) Close() error { return nil }

// TestLiveWorkloadMakesANewCallAfterAFailureAndKeepsTheFramesOfAll runs a
// worker through a call that fails after two frames and a second that delivers
// one and then waits, on a clock the calls move: the failure is one error, the
// three frames count in the window, and the staleness covers both calls.
func TestLiveWorkloadMakesANewCallAfterAFailureAndKeepsTheFramesOfAll(t *testing.T) {
	ms := time.Millisecond
	clock := &liveClock{at: liveEpoch}
	step := func(at, due time.Duration, index uint64) func() (*interoppb.Frame, error) {
		return func() (*interoppb.Frame, error) {
			clock.at = liveEpoch.Add(at)
			return liveFrameAt(index, due), nil
		}
	}
	blocked := make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := []*scriptedLiveStream{
		{steps: []func() (*interoppb.Frame, error){
			step(2*ms, 0, 0),
			step(4*ms, 3*ms, 1),
			func() (*interoppb.Frame, error) {
				clock.at = liveEpoch.Add(5 * ms)
				return nil, errors.New("connection lost")
			},
		}},
		{steps: []func() (*interoppb.Frame, error){
			step(6*ms, 6*ms, 0),
			func() (*interoppb.Frame, error) {
				close(blocked)
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}},
	}
	workload := &liveWorkload{
		open: func(context.Context, *interoppb.LiveRequest, ...trevrpc.CallOption) (liveStream, error) {
			call := calls[0]
			calls = calls[1:]
			return call, nil
		},
		request: &interoppb.LiveRequest{Size: 4, Rate: 100},
		// The window's end plus the grace is far off: the test ends the call.
		grace: time.Hour,
		now:   clock.now,
	}
	w := &benchWorker{timeline: newBenchTimeline(liveEpoch, liveEpoch.Add(10*ms), 5*ms)}
	done := make(chan struct{})
	go func() {
		defer close(done)
		workload.work(ctx, w, liveEpoch, liveEpoch.Add(10*ms))
	}()
	<-blocked
	cancel()
	<-done

	if w.errors != 1 || w.messages != 3 {
		t.Errorf("errors, messages = %d, %d, want 1, 3", w.errors, w.messages)
	}
	// Staleness from the first frame, which arrived at 2 ms; the second call's
	// frame arrives at 6 ms, due then.
	want := []time.Duration{2 * ms, 3 * ms, 1 * ms, 2 * ms, 0, 1 * ms, 2 * ms, 3 * ms}
	if !slices.Equal(w.latencies, want) {
		t.Errorf("latencies = %v, want %v", w.latencies, want)
	}
	if !slices.Equal(w.timeline.msgs, []uint64{2, 1}) {
		t.Errorf("timeline = %v, want [2 1]", w.timeline.msgs)
	}
	// At 100 frames per second the window [0, 10 ms) has the first call's frame
	// 0 due in it, which arrived, and the second call's frame 0, which did too.
	if w.lost != 0 {
		t.Errorf("lost = %d, want 0", w.lost)
	}
}

// TestBenchLiveScenariosReportStalenessOverBothTransports runs both live
// scenarios against the server on loopback and checks the contract of
// bench/README.md: the frames that arrived are the operations and the messages,
// the latencies are positive and ordered percentiles, the rate echoes --rate, a
// reliable call loses nothing, and there are no wire bytes.
func TestBenchLiveScenariosReportStalenessOverBothTransports(t *testing.T) {
	certFile, ports := startBenchServer(t)
	const size, rate, workers, duration = 1000, 200, 2, 0.5
	for _, transport := range []string{"quic", "tcp"} {
		for _, scenario := range []string{"live", "live-droppable"} {
			t.Run(transport+"/"+scenario, func(t *testing.T) {
				t.Parallel()
				stdout := benchLine(t,
					"bench",
					"--addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.Native)),
					"--tcp-addr", net.JoinHostPort("127.0.0.1", strconv.Itoa(ports.QMux)),
					"--ca", certFile,
					"--transport", transport,
					"--scenario", scenario,
					"--size", strconv.Itoa(size),
					"--rate", strconv.Itoa(rate),
					"--concurrency", strconv.Itoa(workers),
					"--duration", strconv.FormatFloat(duration, 'f', -1, 64),
					"--warmup", "0.1",
					"--timeline-ms", "100",
					"--slow-us", "1000000",
				)
				var got struct {
					Scenario    string         `json:"scenario"`
					Transport   string         `json:"transport"`
					Size        int            `json:"size"`
					Ops         float64        `json:"ops"`
					Msgs        float64        `json:"msgs"`
					Lost        float64        `json:"lost"`
					Errors      float64        `json:"errors"`
					Rate        float64        `json:"rate"`
					MsgsPerSec  float64        `json:"msgs_per_sec"`
					BytesPerSec float64        `json:"bytes_per_sec"`
					Latency     *benchLatency  `json:"latency_us"`
					Slow        *float64       `json:"slow"`
					Timeline    map[string]any `json:"timeline"`
				}
				var fields map[string]any
				if err := json.Unmarshal([]byte(stdout), &got); err != nil {
					t.Fatalf("stdout %q is not JSON: %v", stdout, err)
				}
				if err := json.Unmarshal([]byte(stdout), &fields); err != nil {
					t.Fatal(err)
				}
				wantTransport := map[string]string{"quic": "quic", "tcp": "qmux"}[transport]
				if got.Scenario != scenario || got.Transport != wantTransport || got.Size != size || got.Rate != rate || got.Errors != 0 {
					t.Errorf("scenario, transport, size, rate, errors = %v, %v, %v, %v, %v, want %s, %s, %d, %d, 0", got.Scenario, got.Transport, got.Size, got.Rate, got.Errors, scenario, wantTransport, size, rate)
				}
				// Two workers at 200 frames per second for half a second.
				if got.Ops != got.Msgs || got.Msgs < 100 || got.Msgs > 260 {
					t.Errorf("ops, msgs = %v, %v, want equal and about 200", got.Ops, got.Msgs)
				}
				if scenario == "live" && got.Lost != 0 {
					t.Errorf("lost = %v, want 0 on a reliable stream", got.Lost)
				}
				if want := got.Msgs / duration; got.MsgsPerSec != want || got.BytesPerSec != want*size {
					t.Errorf("msgs_per_sec, bytes_per_sec = %v, %v, want %v, %v", got.MsgsPerSec, got.BytesPerSec, want, want*size)
				}
				if got.Latency == nil || !(got.Latency.P50 > 0) || got.Latency.P90 < got.Latency.P50 || got.Latency.P99 < got.Latency.P90 || got.Latency.P999 < got.Latency.P99 {
					t.Errorf("latency_us = %+v, want positive percentiles in order", got.Latency)
				}
				if got.Slow == nil || got.Timeline == nil {
					t.Errorf("slow, timeline = %v, %v, want both with --slow-us and --timeline-ms", got.Slow, got.Timeline)
				}
				if _, has := fields["wire_bytes_per_msg"]; has {
					t.Errorf("wire_bytes_per_msg = %v, want none", fields["wire_bytes_per_msg"])
				}
			})
		}
	}
}
