package main

import (
	"bytes"
	"context"
	"time"

	trevrpc "trev.zip/llc/trevrpc/trevrpc-go"
	"trev.zip/llc/trevrpc/trevrpc-go/cmd/trevrpc-interop/interoppb"
)

const (
	// liveMaxSize is the largest Frame.payload LiveBench sends, the frame limit
	// of the runtimes.
	liveMaxSize = 4 << 20
	// liveMinRate and liveMaxRate bound LiveRequest.rate: the schedule must
	// stay within a time.Duration for as long as a call lives.
	liveMinRate = 1e-3
	liveMaxRate = 1e6
)

// liveOffset returns how long after the start of a LiveBench call frame index
// is due at rate frames per second. The server computes Frame.due_unix_us with
// it, and the bench client computes the start of a call back from a frame.
func liveOffset(index uint64, rate float64) time.Duration {
	return time.Duration(float64(index) * float64(time.Second) / rate)
}

// liveBenchServer implements LiveBench in bench/README.md: frames on a fixed
// schedule until the client cancels the call.
type liveBenchServer struct{}

func (liveBenchServer) Frames(ctx context.Context, request *interoppb.LiveRequest) (trevrpc.MessageStream[*interoppb.Frame], error) {
	frames, err := newLiveFrames(ctx, request, nil)
	if err != nil {
		return nil, err
	}
	return frames, nil
}

func (liveBenchServer) DroppableFrames(ctx context.Context, request *interoppb.LiveRequest) (trevrpc.MessageStream[*interoppb.Frame], error) {
	frames, err := newLiveFrames(ctx, request, func() error { return trevrpc.SupersedeResponses(ctx) })
	if err != nil {
		return nil, err
	}
	return frames, nil
}

// newLiveFrames starts the schedule of a call now. supersede is called right
// before each frame is returned, or is nil.
func newLiveFrames(ctx context.Context, request *interoppb.LiveRequest, supersede func() error) (*liveFrames, error) {
	switch {
	case request.Size > liveMaxSize:
		return nil, trevrpc.InvalidArgument("size is above the frame limit")
	case !(request.Rate >= liveMinRate && request.Rate <= liveMaxRate):
		return nil, trevrpc.InvalidArgument("rate must be between 0.001 and 1000000 frames per second")
	}
	return &liveFrames{
		ctx:       ctx,
		start:     time.Now(),
		rate:      request.Rate,
		payload:   bytes.Repeat([]byte{'x'}, int(request.Size)),
		supersede: supersede,
		now:       time.Now,
		wait:      sleepUntil,
	}, nil
}

// liveFrames yields the frames of a LiveBench call, frame i at i / rate seconds
// after start. The runtime asks for the next frame once it has written the one
// before, so a write that waits for flow control holds the later frames back;
// a call behind its schedule gets the frames it owes at once, in order, each
// with its own due time. It ends only with an error, when the call's context
// does, so the runtime ends the call as the client's cancellation says.
type liveFrames struct {
	ctx     context.Context
	start   time.Time
	rate    float64
	payload []byte
	index   uint64
	// supersede abandons the frames still being written, and is nil for a call
	// that keeps them all.
	supersede func() error
	// now and wait are time.Now and sleepUntil, which tests replace.
	now  func() time.Time
	wait func(ctx context.Context, until time.Time) error
}

func (s *liveFrames) Recv() (*interoppb.Frame, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	due := s.start.Add(liveOffset(s.index, s.rate))
	if s.now().Before(due) {
		if err := s.wait(s.ctx, due); err != nil {
			return nil, err
		}
	}
	if s.supersede != nil {
		if err := s.supersede(); err != nil {
			return nil, err
		}
	}
	frame := &interoppb.Frame{Index: s.index, DueUnixUs: due.UnixMicro(), Payload: s.payload}
	s.index++
	return frame, nil
}

func (*liveFrames) Close() error { return nil }
