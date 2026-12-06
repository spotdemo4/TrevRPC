package main

import (
	"context"
	"fmt"
	"math"
	"time"

	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
	"trev.zip/llc/trevrpc/trevrpc-go/cmd/trevrpc-interop/interoppb"
)

// liveGrace is how long after the measured window a live call keeps receiving
// before the worker cancels it, so that the frames that were due in the window,
// and are still in flight or being retransmitted at its end, are not counted as
// lost. Frames that arrive after it are lost, as a paced echo is after
// pacedDeadline.
const liveGrace = pacedDeadline

// liveSampleInterval is the spacing of the staleness samples.
const liveSampleInterval = time.Millisecond

// liveStream is the response stream of a LiveBench call.
type liveStream interface {
	Recv() (*interoppb.Frame, error)
	Close() error
}

// liveOpen starts a LiveBench call.
type liveOpen func(context.Context, *interoppb.LiveRequest, ...trevrpc.CallOption) (liveStream, error)

// openLive adapts a generated client method to liveOpen.
func openLive(call func(context.Context, *interoppb.LiveRequest, ...trevrpc.CallOption) (trevrpc.ServerStreamingCall[*interoppb.Frame], error)) liveOpen {
	return func(ctx context.Context, request *interoppb.LiveRequest, options ...trevrpc.CallOption) (liveStream, error) {
		stream, err := call(ctx, request, options...)
		if err != nil {
			return nil, err
		}
		return stream, nil
	}
}

// live reports whether the scenario is one of the live ones.
func (c *benchConfig) live() bool {
	return c.scenario == "live" || c.scenario == "live-droppable"
}

// liveRequest returns the request of the live scenarios' calls.
func (c *benchConfig) liveRequest() *interoppb.LiveRequest {
	return &interoppb.LiveRequest{Size: uint32(c.size), Rate: c.rate}
}

// liveArrival is one frame a worker received.
type liveArrival struct {
	// at is when the frame arrived, in nanoseconds since the Unix epoch by the
	// wall clock.
	at int64
	// due is Frame.due_unix_us.
	due   int64
	index uint64
	// call numbers the worker's calls, from 0.
	call int
}

// liveCall is when one of a worker's calls ran, in microseconds since the Unix
// epoch by the wall clock.
type liveCall struct {
	started int64
	// ended is when the call failed or ended, or 0 for the call that ran until
	// the worker cancelled it.
	ended int64
}

// liveWorkload makes one call for the whole run, from the start of the warmup
// until a grace period after the measured window, and keeps what it received.
// A call that fails counts one error in the window, and another is made. The
// staleness, the frames and the loss are worked out after the run, from the
// arrivals, so nothing but the receiving runs during it.
type liveWorkload struct {
	open    liveOpen
	options []trevrpc.CallOption
	request *interoppb.LiveRequest
	// grace is how long after the window the call lasts: liveGrace.
	grace time.Duration
	// now reads the wall clock, or is nil for time.Now.
	now func() time.Time
}

func (l *liveWorkload) work(ctx context.Context, w *benchWorker, start, end time.Time) {
	now := l.now
	if now == nil {
		now = time.Now
	}
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopTimer := time.AfterFunc(end.Add(l.grace).Sub(now()), cancel)
	defer stopTimer.Stop()

	var arrivals []liveArrival
	var calls []liveCall
	for call := 0; callCtx.Err() == nil; call++ {
		started := now().UnixMicro()
		_ = l.receive(callCtx, call, now, &arrivals)
		if callCtx.Err() != nil {
			calls = append(calls, liveCall{started: started})
			break
		}
		calls = append(calls, liveCall{started: started, ended: now().UnixMicro()})
		// The server never ends a call, so whatever ended this one, a failure
		// or a status, is an error.
		if at := now(); !at.Before(start) && at.Before(end) {
			w.errors++
		}
		if sleepUntil(callCtx, now().Add(benchErrorBackoff)) != nil {
			break
		}
	}
	w.recordLive(arrivals, calls, start, end, l.request.Rate)
}

// receive makes one call and appends its frames to arrivals until it ends,
// which is when its context does or it fails.
func (l *liveWorkload) receive(ctx context.Context, call int, now func() time.Time, arrivals *[]liveArrival) error {
	stream, err := l.open(ctx, l.request, l.options...)
	if err != nil {
		return err
	}
	defer closeQuietly(stream)
	for {
		frame, err := stream.Recv()
		at := now()
		if err != nil {
			return err
		}
		if len(frame.Payload) != int(l.request.Size) {
			return fmt.Errorf("frame %d has %d bytes, want %d", frame.Index, len(frame.Payload), l.request.Size)
		}
		*arrivals = append(*arrivals, liveArrival{at: at.UnixNano(), due: frame.DueUnixUs, index: frame.Index, call: call})
	}
}

// recordLive keeps what the arrivals, in order of arrival, say of the measured
// window [start, end): the staleness samples as latencies, the frames that
// arrived in it, and the frames due in it that never arrived. calls are the
// worker's calls, which arrivals name by their position, and rate is the frames
// per second the server was asked for.
func (w *benchWorker) recordLive(arrivals []liveArrival, calls []liveCall, start, end time.Time, rate float64) {
	for _, staleness := range liveStaleness(arrivals, start, end) {
		w.record(staleness)
	}
	for _, arrival := range arrivals {
		at := time.Unix(0, arrival.at)
		if !at.Before(start) && at.Before(end) {
			w.messages++
			w.timeline.add(at, 1)
		}
	}
	w.lost += liveLost(arrivals, calls, start, end, rate)
}

// liveStaleness returns the age of the newest frame at every millisecond t of
// [start, end), from the arrivals in order of arrival: t minus the largest due
// time of the frames that arrived by t, so a frame older than one already
// received changes nothing. Instants before the first frame arrived have no
// newest frame and give no sample.
func liveStaleness(arrivals []liveArrival, start, end time.Time) []time.Duration {
	var samples []time.Duration
	var newest int64
	received := false
	next := 0
	for k := time.Duration(0); ; k++ {
		t := start.Add(k * liveSampleInterval)
		if !t.Before(end) {
			return samples
		}
		at := t.UnixNano()
		for ; next < len(arrivals) && arrivals[next].at <= at; next++ {
			if !received || arrivals[next].due > newest {
				newest, received = arrivals[next].due, true
			}
		}
		if received {
			samples = append(samples, time.Duration(at-newest*int64(time.Microsecond)))
		}
	}
}

// liveLost returns how many frames due inside [start, end) had not arrived
// when the worker cancelled its last call, whether the server superseded or
// reset them, or they were still queued behind others. Each call's frames are
// numbered from 0 and due at its start plus index / rate, which any frame of
// the call gives back, or the time the client started it if no frame arrived, so
// the frames due in the window are a range of indices. A call that failed owes
// only the frames due before it did: the time without a call shows in the
// errors and the staleness.
func liveLost(arrivals []liveArrival, calls []liveCall, start, end time.Time, rate float64) uint64 {
	startUS, endUS := start.UnixMicro(), end.UnixMicro()
	var lost uint64
	for number, call := range calls {
		var frames []liveArrival
		for _, arrival := range arrivals {
			if arrival.call == number {
				frames = append(frames, arrival)
			}
		}
		origin := call.started
		if len(frames) > 0 {
			origin = frames[0].due - liveOffset(frames[0].index, rate).Microseconds()
		}
		until := endUS
		if call.ended != 0 {
			until = min(until, call.ended)
		}
		first, after := liveDueBefore(startUS-origin, rate), liveDueBefore(until-origin, rate)
		if after <= first {
			continue
		}
		var received uint64
		for _, frame := range frames {
			if frame.index >= first && frame.index < after {
				received++
			}
		}
		lost += after - first - received
	}
	return lost
}

// liveDueBefore returns how many frames of a call at rate frames per second
// are due before us microseconds after its start: the index of the first one
// due at us or later.
func liveDueBefore(us int64, rate float64) uint64 {
	if us <= 0 {
		return 0
	}
	n := uint64(math.Ceil(float64(us) * rate / 1e6))
	for n > 0 && liveOffset(n-1, rate).Microseconds() >= us {
		n--
	}
	for liveOffset(n, rate).Microseconds() < us {
		n++
	}
	return n
}
