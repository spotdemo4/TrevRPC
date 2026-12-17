package trevrpc

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
)

func TestSupersedeFiltersSelectMessagesByTheirOptions(t *testing.T) {
	message := MessageOptions{Group: 5, Layer: 2}
	for _, test := range []struct {
		name    string
		filters []SupersedeFilter
		want    bool
	}{
		{"no filter selects every message", nil, true},
		{"an older group", []SupersedeFilter{BeforeGroup(5)}, false},
		{"a newer group", []SupersedeFilter{BeforeGroup(6)}, true},
		{"the message's layer", []SupersedeFilter{FromLayer(2)}, true},
		{"a lower layer", []SupersedeFilter{FromLayer(1)}, true},
		{"a higher layer", []SupersedeFilter{FromLayer(3)}, false},
		{"layer zero", []SupersedeFilter{FromLayer(0)}, true},
		{"group zero", []SupersedeFilter{BeforeGroup(0)}, false},
		{"neither of two", []SupersedeFilter{BeforeGroup(5), FromLayer(3)}, false},
		{"either of two", []SupersedeFilter{BeforeGroup(5), FromLayer(2)}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := supersedeMatches(test.filters, message); got != test.want {
				t.Fatalf("supersedeMatches(%v, %+v) = %v, want %v", test.filters, message, got, test.want)
			}
		})
	}
}

// taggedBatchOf is batchOf with each message sent with the options at the same
// index.
func taggedBatchOf(options []MessageOptions, bodies ...string) []encodedMessage {
	batch := batchOf(bodies...)
	for i := range batch {
		batch[i].options = options[i]
	}
	return batch
}

// supersedeWritten sends the messages of batch, with options, on streams that
// stay unfinished, supersedes them with filters, and returns which of the
// streams were reset.
func supersedeWritten(t *testing.T, options []MessageOptions, filters ...SupersedeFilter) []bool {
	t.Helper()
	uni := newFakeUniStreams()
	uni.tryOK, uni.gated = false, true
	mux := meshWithStreams(t, false, uni)
	flow := sendingFlow(t, mux, true)
	bodies := make([]string, len(options))
	for i := range bodies {
		bodies[i] = "message"
	}
	if err := flow.sendMessageStreams(context.Background(), taggedBatchOf(options, bodies...)); err != nil {
		t.Fatal(err)
	}
	flow.supersedeMessageStreams(filters)
	streams := uni.streams()
	reset := make([]bool, len(streams))
	for i, stream := range streams {
		reset[i] = stream.wasAbandoned()
	}
	// The streams that were spared are still being written; ending the test
	// abandons them.
	return reset
}

func TestASupersedeOfOlderGroupsSparesTheNewerGroupsUnfinishedMessages(t *testing.T) {
	// A keyframe of group 2 is still being written when the sender moves on
	// to group 2 and supersedes what is left of group 1.
	reset := supersedeWritten(t, []MessageOptions{{Group: 1}, {Group: 1, Layer: 1}, {Group: 2}, {Group: 3}}, BeforeGroup(2))
	if want := []bool{true, true, false, false}; !slices.Equal(reset, want) {
		t.Fatalf("reset = %v, want %v", reset, want)
	}
}

func TestASupersedeOfALayerSparesTheLowerLayers(t *testing.T) {
	reset := supersedeWritten(t, []MessageOptions{{Layer: 0}, {Layer: 2}, {Group: 1, Layer: 1}, {Group: 1, Layer: 0}}, FromLayer(1))
	if want := []bool{false, true, true, false}; !slices.Equal(reset, want) {
		t.Fatalf("reset = %v, want %v", reset, want)
	}
}

func TestASupersedeWithSeveralFiltersAbandonsWhatAnyOfThemSelects(t *testing.T) {
	reset := supersedeWritten(t, []MessageOptions{{Group: 1}, {Group: 2, Layer: 1}, {Group: 2}}, BeforeGroup(2), FromLayer(1))
	if want := []bool{true, true, false}; !slices.Equal(reset, want) {
		t.Fatalf("reset = %v, want %v", reset, want)
	}
}

func TestASupersedeWithoutFiltersAbandonsEveryTag(t *testing.T) {
	reset := supersedeWritten(t, []MessageOptions{{}, {Group: 7, Layer: 3}})
	if want := []bool{true, true}; !slices.Equal(reset, want) {
		t.Fatalf("reset = %v, want %v", reset, want)
	}
}

func TestTheRequestsOfAClientCallCarryTheOptionsTheyWereSentWith(t *testing.T) {
	pipe := newBufferedMessagePipe[*testMessage](context.Background(), 4)
	encoded := newEncodeStream[*testMessage](pipe)
	sent := []MessageOptions{{Group: 3, Layer: 1}, {}, {Group: 4}}
	for i, options := range sent {
		if i == 1 {
			// Send is SendWithOptions with the zero options.
			if err := pipe.Send(&testMessage{Value: "plain"}); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := pipe.SendWithOptions(&testMessage{Value: "tagged"}, options); err != nil {
			t.Fatal(err)
		}
	}
	// The first through Recv, the others as they are ready.
	first, err := encoded.Recv()
	if err != nil {
		t.Fatal(err)
	}
	got := []MessageOptions{first.options}
	ready := encoded.(readyReceiver[encodedMessage])
	for range 2 {
		message, ok, err := ready.recvReady()
		if err != nil || !ok {
			t.Fatalf("recvReady = %v, %v", ok, err)
		}
		got = append(got, message.options)
	}
	for i := range sent {
		if got[i] != sent[i] {
			t.Fatalf("message %d options = %+v, want %+v", i, got[i], sent[i])
		}
	}
}

func TestSetMessageOptionsTagsTheResponsesTheHandlerYieldsAfterIt(t *testing.T) {
	ctx := NewHandlerContext(context.Background(), HandlerContext{})
	want := []MessageOptions{{}, {Group: 1}, {Group: 1, Layer: 2}, {Group: 1, Layer: 2}}
	responses := StreamFromSeq(func(yield func(*testMessage, error) bool) {
		// The first message is yielded before any options are set.
		if !yield(&testMessage{Value: "untagged"}, nil) {
			return
		}
		for i, options := range want[1:] {
			// The last message keeps the options set for the one before it.
			if i < 2 {
				if err := SetMessageOptions(ctx, options); err != nil {
					t.Error(err)
				}
			}
			if !yield(&testMessage{Value: "tagged"}, nil) {
				return
			}
		}
	})
	encoded := newResponseEncodeStream(ctx, responses)
	for i, options := range want {
		message, err := encoded.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if message.options != options {
			t.Fatalf("response %d options = %+v, want %+v", i, message.options, options)
		}
	}
	if err := SetMessageOptions(context.Background(), MessageOptions{}); !errors.Is(err, ErrNoHandlerContext) {
		t.Fatalf("SetMessageOptions outside a handler = %v, want ErrNoHandlerContext", err)
	}
}

func TestASupersedeOfOlderGroupsAlsoDropsTheirMessagesTakenAfterIt(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, false, uni)
	flow := sendingFlow(t, mux, true)
	flow.supersedeMessageStreams([]SupersedeFilter{BeforeGroup(3)})
	// A lower BeforeGroup, and the other filters, leave the floor where it is.
	flow.supersedeMessageStreams([]SupersedeFilter{BeforeGroup(1)})
	flow.supersedeMessageStreams([]SupersedeFilter{FromLayer(0)})
	flow.supersedeMessageStreams(nil)
	// Messages of the older groups that the runtime takes only now, such as
	// those it read ahead of the supersede, and untagged ones, are dropped
	// without a stream; those of group 3 and later go out.
	options := []MessageOptions{{Group: 2}, {}, {Group: 3}, {Group: 2, Layer: 1}, {Group: 4}}
	if err := flow.sendMessageStreams(context.Background(), taggedBatchOf(options, "2", "untagged", "3", "2 again", "4")); err != nil {
		t.Fatal(err)
	}
	if got := len(uni.streams()); got != 2 {
		t.Fatalf("%d streams opened, want 2: groups 3 and 4", got)
	}
	if err := flow.finishMessageStreams(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := flow.appendStreamCount(nil); !bytes.Equal(got, appendStreamCountFrame(nil, 2)) {
		t.Fatalf("count = %x, want STREAM_COUNT 2", got)
	}
}

func TestAMessageWaitingForAStreamIsDroppedWhenASupersedeRaisesTheFloorPastIt(t *testing.T) {
	uni := newFakeUniStreams()
	uni.tryOK, uni.gated = false, true
	mux := meshWithStreams(t, false, uni)
	flow := sendingFlow(t, mux, true)
	// Group 2 takes every slot, and stays being written.
	full := make([]MessageOptions, messageStreamLimit)
	for i := range full {
		full[i] = MessageOptions{Group: 2}
	}
	bodies := make([]string, messageStreamLimit)
	for i := range bodies {
		bodies[i] = "held"
	}
	if err := flow.sendMessageStreams(context.Background(), taggedBatchOf(full, bodies...)); err != nil {
		t.Fatal(err)
	}
	// A message of group 1 is sent while group 2 holds every slot, and group 2
	// is superseded: whether the message was still waiting for a slot or not
	// taken yet, it is now below the floor and is dropped.
	sent := make(chan error, 1)
	go func() {
		sent <- flow.sendMessageStreams(context.Background(), taggedBatchOf([]MessageOptions{{Group: 1}}, "late"))
	}()
	// Abandoning the group 2 streams frees their slots.
	flow.supersedeMessageStreams([]SupersedeFilter{BeforeGroup(3)})
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	if got := len(uni.streams()); got != messageStreamLimit {
		t.Fatalf("%d streams opened, want %d: the late message has none", got, messageStreamLimit)
	}
}

func TestAMessageStreamTakesItsMessagesUrgencyWithTheCallsIncrementalFlag(t *testing.T) {
	uni := newFakeUniStreams()
	mux := meshWithStreams(t, false, uni)
	flow := sendingFlow(t, mux, true)

	send := func(options ...MessageOptions) {
		t.Helper()
		bodies := make([]string, len(options))
		for i := range bodies {
			bodies[i] = "frame"
		}
		if err := flow.sendMessageStreams(context.Background(), taggedBatchOf(options, bodies...)); err != nil {
			t.Fatal(err)
		}
	}
	priorityOf := func(i int) []callPriority {
		t.Helper()
		stream := uni.streams()[i]
		stream.mu.Lock()
		defer stream.mu.Unlock()
		return append([]callPriority(nil), stream.priorities...)
	}

	// A call without a priority: the message's urgency, incremental as an
	// unprioritized call ranks; a message without one gets none.
	send(MessageOptions{Priority: MessageUrgency(1)}, MessageOptions{})
	if got, want := priorityOf(0), []callPriority{{Urgency: 1, Incremental: true}}; !slices.Equal(got, want) {
		t.Fatalf("stream 0 priority = %v, want %v", got, want)
	}
	if got := priorityOf(1); len(got) != 0 {
		t.Fatalf("stream 1 priority = %v, want none", got)
	}

	// A non-incremental call at urgency 5: the message keeps its urgency and
	// takes the call's flag; an urgency above 7 counts as 7; a message without
	// one takes the call's.
	flow.setPriority(callPriority{Urgency: 5, Incremental: false})
	send(MessageOptions{Priority: MessageUrgency(2)}, MessageOptions{Priority: MessageUrgency(200)}, MessageOptions{})
	for i, want := range []callPriority{{Urgency: 2}, {Urgency: 7}, {Urgency: 5}} {
		if got := priorityOf(2 + i); !slices.Equal(got, []callPriority{want}) {
			t.Fatalf("stream %d priority = %v, want %v", 2+i, got, want)
		}
	}

	// The call's priority changes: only the messages without an urgency of
	// their own follow it.
	flow.setPriority(callPriority{Urgency: 6, Incremental: true})
	send(MessageOptions{Priority: MessageUrgency(2)}, MessageOptions{})
	for i, want := range []callPriority{{Urgency: 2, Incremental: true}, {Urgency: 6, Incremental: true}} {
		if got := priorityOf(5 + i); !slices.Equal(got, []callPriority{want}) {
			t.Fatalf("stream %d priority = %v, want %v", 5+i, got, want)
		}
	}
}

func TestMessageUrgencyClampsAndTheZeroValueTakesTheCalls(t *testing.T) {
	if _, set := (MessagePriority{}).Urgency(); set {
		t.Fatal("the zero MessagePriority has an urgency of its own")
	}
	for _, test := range []struct{ in, want uint8 }{{0, 0}, {7, 7}, {8, 7}, {255, 7}} {
		if got, set := MessageUrgency(test.in).Urgency(); !set || got != test.want {
			t.Fatalf("MessageUrgency(%d).Urgency() = %d, %v; want %d, true", test.in, got, set, test.want)
		}
	}
}
