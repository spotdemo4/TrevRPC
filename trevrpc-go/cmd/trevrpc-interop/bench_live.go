package main

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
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
	return c.scenario == "live" || c.scenario == "live-droppable" || c.video()
}

// video reports whether the scenario is one of the live ones whose frames are
// video-shaped: live-video, live-video-layers and live-video-urgent.
func (c *benchConfig) video() bool {
	return strings.HasPrefix(c.scenario, "live-video")
}

// liveKeyframeScale is how many times as large as a delta frame (--size) a
// keyframe of the video scenarios is.
const liveKeyframeScale = 4

// liveVideoGOP returns the frames of a group of pictures of the video
// scenarios at rate frames per second: a keyframe a second, at least one.
func liveVideoGOP(rate float64) uint32 {
	return uint32(max(math.Round(rate), 1))
}

// liveRequest returns the request of the live scenarios' calls. The video
// scenarios ask for a keyframe a second, liveKeyframeScale times as large as a
// delta frame: live-video supersedes only the groups before each keyframe,
// live-video-layers sheds layer 1 before each delta frame too, and
// live-video-urgent also sends keyframes at urgency 0.
func (c *benchConfig) liveRequest() *interoppb.LiveRequest {
	request := &interoppb.LiveRequest{Size: uint32(c.size), Rate: c.rate}
	if !c.video() {
		return request
	}
	request.Gop = liveVideoGOP(c.rate)
	request.KeyframeSize = uint32(c.size * liveKeyframeScale)
	if c.scenario != "live-video" {
		request.Shed = interoppb.LiveShed_LIVE_SHED_LAYERS
	}
	if c.scenario == "live-video-urgent" {
		request.KeyframeUrgency = proto.Uint32(0)
	}
	return request
}

// liveVideoWorkload is the workload of the video scenarios, on DroppableFrames.
func liveVideoWorkload(clients benchClients, config benchConfig, _ benchPayload) benchWorkload {
	return &liveWorkload{open: openLive(clients.live.DroppableFrames), options: config.callOptions(), request: config.liveRequest(), grace: liveGrace}
}

// meanFrameSize returns the mean payload of the scenario's messages: --size,
// but for the video scenarios, whose keyframes are larger, the mean over a
// group of pictures.
func (c *benchConfig) meanFrameSize() float64 {
	if !c.video() {
		return float64(c.size)
	}
	gop := float64(liveVideoGOP(c.rate))
	return float64(c.size) * (gop - 1 + liveKeyframeScale) / gop
}

// keyframeLatencies returns the percentiles of the sorted keyframe latencies of
// a video scenario, and nil for any other scenario or none.
func (c *benchConfig) keyframeLatencies(sorted []time.Duration) *benchLatency {
	if !c.video() {
		return nil
	}
	return latencyPercentiles(sorted)
}

// keyframeCount returns count for a video scenario, and nil for any other.
func (c *benchConfig) keyframeCount(count uint64) *uint64 {
	if !c.video() {
		return nil
	}
	return &count
}

// liveFrameSize returns the payload length of frame index of request.
func liveFrameSize(request *interoppb.LiveRequest, index uint64) int {
	if request.Gop != 0 && request.KeyframeSize != 0 && index%uint64(request.Gop) == 0 {
		return int(request.KeyframeSize)
	}
	return int(request.Size)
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
	if gop := l.request.Gop; gop != 0 {
		// Video-shaped frames count once they can be decoded.
		arrivals = liveDecodable(arrivals, gop)
		latencies, lost := liveKeyframes(arrivals, calls, gop, start, end, end.Add(l.grace), l.request.Rate)
		w.keyframes = append(w.keyframes, latencies...)
		w.keyframesLost += lost
	}
	w.recordLive(arrivals, calls, start, end, l.request.Rate)
}

// liveDecodable returns the arrivals of video-shaped frames in groups of
// pictures of gop frames (see LiveRequest.gop) that can be decoded, in the
// order they could be, each at the time it could be: when it and every frame
// it depends on had arrived. A keyframe depends on nothing, a layer 0 delta
// frame on the layer 0 frames before it in its group, back to the keyframe,
// and a layer 1 one on those up to the layer 0 frame right before it.
func liveDecodable(arrivals []liveArrival, gop uint32) []liveArrival {
	type key struct {
		call  int
		index uint64
	}
	at := make(map[key]int64, len(arrivals))
	for _, arrival := range arrivals {
		at[key{arrival.call, arrival.index}] = arrival.at
	}
	decodable := make([]liveArrival, 0, len(arrivals))
	for _, arrival := range arrivals {
		position := arrival.index % uint64(gop)
		first := arrival.index - position
		ready, ok := arrival.at, true
		// The layer 0 frames it depends on: every even position before its own.
		for q := uint64(0); q < position && ok; q += 2 {
			var depends int64
			if depends, ok = at[key{arrival.call, first + q}]; ok {
				ready = max(ready, depends)
			}
		}
		if ok {
			arrival.at = ready
			decodable = append(decodable, arrival)
		}
	}
	slices.SortStableFunc(decodable, func(a, b liveArrival) int { return cmp.Compare(a.at, b.at) })
	return decodable
}

// liveKeyframes returns how long after it was due each keyframe of groups of
// gop frames due in [start, end) arrived, from the decodable arrivals, and how
// many of those keyframes never arrived. A keyframe that never arrived counts
// at the end of its call less its due time, a lower bound: when the call
// failed, or cutoff for the call the worker cancelled. Its frames are due as
// liveDueRange says.
func liveKeyframes(arrivals []liveArrival, calls []liveCall, gop uint32, start, end, cutoff time.Time, rate float64) (latencies []time.Duration, lost uint64) {
	type key struct {
		call  int
		index uint64
	}
	arrived := make(map[key]int64)
	for _, arrival := range arrivals {
		if arrival.index%uint64(gop) == 0 {
			arrived[key{arrival.call, arrival.index}] = arrival.at
		}
	}
	for number, call := range calls {
		origin, first, after := liveDueRange(arrivals, number, call, start, end, rate)
		ended := cutoff.UnixNano()
		if call.ended != 0 {
			ended = call.ended * int64(time.Microsecond)
		}
		for index := (first + uint64(gop) - 1) / uint64(gop) * uint64(gop); index < after; index += uint64(gop) {
			due := (origin + liveOffset(index, rate).Microseconds()) * int64(time.Microsecond)
			at, ok := arrived[key{number, index}]
			if !ok {
				at = ended
				lost++
			}
			latencies = append(latencies, time.Duration(at-due))
		}
	}
	return latencies, lost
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
		if want := liveFrameSize(l.request, frame.Index); len(frame.Payload) != want {
			return fmt.Errorf("frame %d has %d bytes, want %d", frame.Index, len(frame.Payload), want)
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
// reset them, or they were still queued behind others, with the frames due as
// liveDueRange says: the time without a call shows in the errors and the
// staleness.
func liveLost(arrivals []liveArrival, calls []liveCall, start, end time.Time, rate float64) uint64 {
	var lost uint64
	for number, call := range calls {
		_, first, after := liveDueRange(arrivals, number, call, start, end, rate)
		var received uint64
		for _, arrival := range arrivals {
			if arrival.call == number && arrival.index >= first && arrival.index < after {
				received++
			}
		}
		lost += after - first - received
	}
	return lost
}

// liveDueRange returns the start of call number of a worker's calls, in
// microseconds since the Unix epoch, and the indices [first, after) of its
// frames due inside [start, end). Each call's frames are numbered from 0 and
// due at its start plus index / rate, which any frame of the call gives back,
// or the time the client started it if no frame arrived. A call that failed
// owes only the frames due before it did.
func liveDueRange(arrivals []liveArrival, number int, call liveCall, start, end time.Time, rate float64) (origin int64, first, after uint64) {
	origin = call.started
	for _, arrival := range arrivals {
		if arrival.call == number {
			origin = arrival.due - liveOffset(arrival.index, rate).Microseconds()
			break
		}
	}
	until := end.UnixMicro()
	if call.ended != 0 {
		until = min(until, call.ended)
	}
	first, after = liveDueBefore(start.UnixMicro()-origin, rate), liveDueBefore(until-origin, rate)
	return origin, first, max(after, first)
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
