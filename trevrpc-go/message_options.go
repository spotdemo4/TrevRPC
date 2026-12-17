package trevrpc

import (
	"context"
	"sync"
	"sync/atomic"
)

// MessageOptions are the options of one message of a droppable or unreliable
// direction: a tag, its group and layer, by which a supersede can abandon some
// of the unfinished messages instead of all of them (see SupersedeFilter), and
// a priority of its own. They stay with the sender and are never sent. The zero
// value, which every message has unless it is given another, is group 0 and
// layer 0, with the call's priority.
//
// Set it with the SendWithOptions method of client calls, and with
// SetMessageOptions in a handler.
type MessageOptions struct {
	// Group says which independently usable run of messages the message
	// belongs to, such as a group of pictures, which begins with a keyframe
	// that nothing before it is needed to decode. Groups are meant to
	// increase: BeforeGroup abandons the messages of the groups below one.
	Group uint64
	// Layer says how much the other messages depend on the message: 0 for the
	// base, which the others need, and higher for messages fewer others need,
	// such as the frames of a temporal layer that no other frame refers to.
	// FromLayer abandons the messages of a layer and above.
	Layer uint8
	// Priority, when made with MessageUrgency, gives the message's stream an
	// urgency of its own instead of the call's, such as a keyframe or an audio
	// frame that should go ahead of the video frames the call queued before it.
	// The zero value takes the call's priority.
	Priority MessagePriority
}

// MessagePriority is the priority of one message's stream; see
// MessageOptions.Priority. Make one with MessageUrgency.
type MessagePriority struct {
	urgency uint8
	set     bool
}

// MessageUrgency returns the priority of a message whose stream takes urgency,
// with the meaning of WithPriority's (0, most urgent, to 7; larger values
// count as 7), instead of the call's urgency. The stream keeps the call's
// incremental flag (incremental for a call without a priority), so the
// messages of one urgency still take turns or go one at a time as the call's
// would. It keeps that urgency when the call's priority changes while the
// message waits, by SetPriority or SetResponsePriority: only the messages
// without one follow the call.
//
// It matters only to the messages that go on message streams, on transports
// that schedule streams by priority: native QUIC, not WebTransport, whose Go
// implementation has none. Datagrams have no priority.
func MessageUrgency(urgency uint8) MessagePriority {
	return MessagePriority{urgency: min(urgency, maxUrgency), set: true}
}

// Urgency returns the message's own urgency, and false for a message that
// takes the call's priority.
func (p MessagePriority) Urgency() (uint8, bool) {
	return p.urgency, p.set
}

// SupersedeFilter selects which unfinished messages a supersede abandons, by
// their MessageOptions. Make one with BeforeGroup or FromLayer. A supersede
// given several abandons the messages that any of them selects, and one given
// none abandons every unfinished message, whatever its tag.
type SupersedeFilter struct {
	value uint64
	kind  supersedeFilterKind
}

type supersedeFilterKind uint8

const (
	filterBeforeGroup supersedeFilterKind = iota + 1
	filterFromLayer
)

// BeforeGroup selects the messages whose group is below group. Superseding
// with it right before the first message of a new group, such as a keyframe,
// abandons what is left of the older groups without touching the messages of
// group, or of later groups, that are still being written.
//
// Unlike the other filters, it lasts: the sender also drops every message of a
// group below group that it takes for a message stream afterwards, so the
// messages of older groups that the runtime has read ahead of the supersede, or
// that wait in a batch or in a buffer of the application's, do not go out after
// it either. A call that supersedes by group should therefore tag every
// message: an untagged one is group 0, which any BeforeGroup above 0 drops.
func BeforeGroup(group uint64) SupersedeFilter {
	return SupersedeFilter{value: group, kind: filterBeforeGroup}
}

// FromLayer selects the messages whose layer is layer or higher, in every
// group. Superseding with it sheds the messages that fewer others depend on
// and keeps the lower layers, such as the base layer of a video, decodable.
// FromLayer(0) selects every message.
func FromLayer(layer uint8) SupersedeFilter {
	return SupersedeFilter{value: uint64(layer), kind: filterFromLayer}
}

// supersedeMatches reports whether a supersede with filters abandons a message
// sent with options: any filter that selects it does, and no filter selects
// every message.
func supersedeMatches(filters []SupersedeFilter, options MessageOptions) bool {
	if len(filters) == 0 {
		return true
	}
	for _, filter := range filters {
		switch filter.kind {
		case filterBeforeGroup:
			if options.Group < filter.value {
				return true
			}
		case filterFromLayer:
			if uint64(options.Layer) >= filter.value {
				return true
			}
		}
	}
	return false
}

// supersedeGroupFloor returns the highest group below which filters abandon
// every message, which the sender keeps abandoning messages below, or 0.
func supersedeGroupFloor(filters []SupersedeFilter) uint64 {
	var floor uint64
	for _, filter := range filters {
		if filter.kind == filterBeforeGroup {
			floor = max(floor, filter.value)
		}
	}
	return floor
}

// handlerMessageOptions holds the MessageOptions a handler set with
// SetMessageOptions, which the response messages that the runtime takes from
// its stream are tagged with.
type handlerMessageOptions struct {
	// set is whether the handler ever set them, so a call whose handler never
	// does reads nothing else.
	set atomic.Bool
	mu  sync.Mutex
	// options are the latest ones the handler set.
	options MessageOptions
}

func (h *handlerMessageOptions) store(options MessageOptions) {
	h.mu.Lock()
	h.options = options
	h.mu.Unlock()
	h.set.Store(true)
}

func (h *handlerMessageOptions) load() MessageOptions {
	if h == nil || !h.set.Load() {
		return MessageOptions{}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.options
}

// SetMessageOptions tags the response messages of the call that ctx, a
// handler's context, belongs to: every message that the runtime takes from the
// handler's response stream from now on gets options, until the next call.
// SupersedeResponses can then abandon the unfinished ones by their tag (see
// SupersedeFilter), and a message whose options have a priority of its own
// (see MessageUrgency) goes on a stream of that urgency.
//
// The runtime takes a message right when the stream yields it, in the
// goroutine that reads the stream, so a stream made with StreamFromSeq that
// sets the options right before it yields a message tags exactly that message:
//
//	return trevrpc.StreamFromSeq(func(yield func(*Frame, error) bool) {
//		for frame := range frames {
//			if frame.Keyframe {
//				group++
//				_ = trevrpc.SupersedeResponses(ctx, trevrpc.BeforeGroup(group))
//			}
//			_ = trevrpc.SetMessageOptions(ctx, trevrpc.MessageOptions{Group: group, Layer: frame.Layer})
//			if !yield(frame, nil) {
//				return
//			}
//		}
//	}), nil
//
// A stream that produces its messages on another goroutine, such as one that
// reads a channel, has no such order, and its messages may take options set
// for a later one.
//
// Tags matter only to the messages that go on message streams, as
// SupersedeResponses describes. ErrNoHandlerContext is returned for a context
// that is not a handler's.
func SetMessageOptions(ctx context.Context, options MessageOptions) error {
	state, ok := ctx.Value(handlerContextKey{}).(*callState)
	if !ok {
		return ErrNoHandlerContext
	}
	state.messageOptions.store(options)
	return nil
}

// handlerMessageOptionsFromContext returns the message options of the
// handler's call that ctx belongs to, or nil outside a handler.
func handlerMessageOptionsFromContext(ctx contextValuer) *handlerMessageOptions {
	state, ok := ctx.Value(handlerContextKey{}).(*callState)
	if !ok {
		return nil
	}
	return &state.messageOptions
}
