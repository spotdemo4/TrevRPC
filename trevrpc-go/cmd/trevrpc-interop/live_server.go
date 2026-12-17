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
	frames, err := newLiveFrames(ctx, request, droppableBeforeFrame(ctx, request))
	if err != nil {
		return nil, err
	}
	return frames, nil
}

// liveShape is where a frame stands among the frames of a call; see
// LiveRequest.gop. Frames that stand on their own have the zero shape.
type liveShape struct {
	group    uint64
	layer    uint8
	keyframe bool
}

// liveShapeOf returns the shape of frame index of a call whose groups of
// pictures have gop frames, or the zero shape for gop 0.
func liveShapeOf(index uint64, gop uint32) liveShape {
	if gop == 0 {
		return liveShape{}
	}
	position := index % uint64(gop)
	return liveShape{group: index / uint64(gop), layer: uint8(position % 2), keyframe: position == 0}
}

// droppableBeforeFrame returns what DroppableFrames does right before each
// frame: supersede the frames still being written, and tag the frame, as
// liveDroppablePlan says.
func droppableBeforeFrame(ctx context.Context, request *interoppb.LiveRequest) func(liveShape) error {
	return func(shape liveShape) error {
		plan := liveDroppablePlan(request, shape)
		if plan.supersede {
			if err := trevrpc.SupersedeResponses(ctx, plan.filters...); err != nil {
				return err
			}
		}
		if request.Gop == 0 {
			return nil
		}
		return trevrpc.SetMessageOptions(ctx, plan.options)
	}
}

// liveDroppable is what DroppableFrames does right before a frame.
type liveDroppable struct {
	// supersede says to supersede the frames still being written, those that
	// filters select (all of them, without filters).
	supersede bool
	filters   []trevrpc.SupersedeFilter
	// options are the frame's message options.
	options trevrpc.MessageOptions
}

// liveDroppablePlan returns what DroppableFrames does right before the frame
// of shape: for frames that stand on their own, supersede every frame still
// being written; for video-shaped ones, supersede the groups before a
// keyframe's, and with LIVE_SHED_LAYERS layer 1 and above before a delta
// frame, and send the frame with its group and layer, and a keyframe with
// keyframe_urgency, as message options.
func liveDroppablePlan(request *interoppb.LiveRequest, shape liveShape) liveDroppable {
	if request.Gop == 0 {
		return liveDroppable{supersede: true}
	}
	plan := liveDroppable{options: trevrpc.MessageOptions{Group: shape.group, Layer: shape.layer}}
	switch {
	case shape.keyframe:
		// Nothing of the older groups is worth sending after a keyframe.
		plan.supersede, plan.filters = true, []trevrpc.SupersedeFilter{trevrpc.BeforeGroup(shape.group)}
		if request.KeyframeUrgency != nil {
			plan.options.Priority = trevrpc.MessageUrgency(uint8(min(request.GetKeyframeUrgency(), 255)))
		}
	case request.Shed == interoppb.LiveShed_LIVE_SHED_LAYERS:
		plan.supersede, plan.filters = true, []trevrpc.SupersedeFilter{trevrpc.FromLayer(1)}
	}
	return plan
}

// newLiveFrames starts the schedule of a call now. beforeFrame is called with
// each frame's shape right before the frame is returned, or is nil.
func newLiveFrames(ctx context.Context, request *interoppb.LiveRequest, beforeFrame func(liveShape) error) (*liveFrames, error) {
	switch {
	case request.Size > liveMaxSize, request.KeyframeSize > liveMaxSize:
		return nil, trevrpc.InvalidArgument("size is above the frame limit")
	case !(request.Rate >= liveMinRate && request.Rate <= liveMaxRate):
		return nil, trevrpc.InvalidArgument("rate must be between 0.001 and 1000000 frames per second")
	}
	payload := bytes.Repeat([]byte{'x'}, int(request.Size))
	keyframe := payload
	if request.Gop != 0 && request.KeyframeSize != 0 {
		keyframe = bytes.Repeat([]byte{'x'}, int(request.KeyframeSize))
	}
	return &liveFrames{
		ctx:         ctx,
		start:       time.Now(),
		rate:        request.Rate,
		gop:         request.Gop,
		payload:     payload,
		keyframe:    keyframe,
		beforeFrame: beforeFrame,
		now:         time.Now,
		wait:        sleepUntil,
	}, nil
}

// liveFrames yields the frames of a LiveBench call, frame i at i / rate seconds
// after start. The runtime asks for the next frame once it has written the one
// before, so a write that waits for flow control holds the later frames back;
// a call behind its schedule gets the frames it owes at once, in order, each
// with its own due time. It ends only with an error, when the call's context
// does, so the runtime ends the call as the client's cancellation says.
type liveFrames struct {
	ctx   context.Context
	start time.Time
	rate  float64
	// gop is LiveRequest.gop: the frames of a group of pictures, or 0.
	gop uint32
	// payload is a delta frame's, or every frame's for gop 0, and keyframe a
	// keyframe's.
	payload, keyframe []byte
	index             uint64
	// beforeFrame abandons the frames still being written, and tags the next,
	// for a call that may drop them, and is nil for one that keeps them all.
	beforeFrame func(liveShape) error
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
	shape := liveShapeOf(s.index, s.gop)
	if s.beforeFrame != nil {
		if err := s.beforeFrame(shape); err != nil {
			return nil, err
		}
	}
	payload := s.payload
	if shape.keyframe {
		payload = s.keyframe
	}
	frame := &interoppb.Frame{Index: s.index, DueUnixUs: due.UnixMicro(), Payload: payload}
	s.index++
	return frame, nil
}

func (*liveFrames) Close() error { return nil }
